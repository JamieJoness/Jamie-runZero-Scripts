#!/usr/bin/env python3
"""Migrate runZero configuration and retained task data from self-hosted to SaaS.

Set RZ_SOURCE_URL, RZ_TARGET_URL and one pair of API keys as described in README.md.
Preview by default. Only --apply with a confirmed target ID can change SaaS.
Keep the same state directory when resuming a migration.

Schedule staging creates future schedules active before requesting a pause.
If interrupted, check SaaS Tasks immediately.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import http.client
import ipaddress
import json
import os
import re
import shutil
import sqlite3
import ssl
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import zlib
from collections import Counter
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, BinaryIO, Dict, Iterable, Iterator, Optional
from urllib.parse import urlencode, urljoin, urlsplit


Row = Dict[str, Any]
API_ROOT = "/api/v1.0"
SAAS_HOSTS = {"console.runzero.com", "console-eu.runzero.com"}
NIL = str(uuid.UUID(int=0))
ARCHIVE_TYPES = {"scan", "import", "connector", "sample"}
TASK_FIELDS = (
    "id,organization_id,site_id,name,description,type,status,created_at,hidden,"
    "source_id,custom_integration_id,recur,recur_frequency,recur_next,start_time,"
    "grace_period,template_id,agent_id,agent_name,explorer_group_id,hosted_zone_id"
)
ASSET_FIELDS = (
    "id,organization_id,site_id,addresses,addresses_extra,macs,tags,comments,"
    "criticality,criticality_rank,ownership"
)
CUSTOM_KEYS = ("custom-integration-id", "_custom-integration-id")
CONFIG_FIELDS = {"type", "ts", "probes", "addresses", "networks", "scan_targets",
                 "seed_targets", "disc_targets", "version", "targets"}
PORTABLE_PARAMS = set(
    "targets excludes nameservers probes scan-tags rate max-host-rate passes "
    "max-attempts max-sockets max-group-size max-ttl tos tcp-ports tcp-excludes "
    "screenshots subnet-ping subnet-ping-probes subnet-ping-net-size "
    "subnet-ping-sample-rate host-ping host-ping-probes".split()
)


class Problem(RuntimeError):
    def __init__(self, message: str, status: int = 0):
        super().__init__(message)
        self.status = status


def uid(value: Any, label: str = "ID") -> str:
    if not isinstance(value, str) or not value or value == NIL:
        raise Problem(f"Missing {label}")
    try:
        result = str(uuid.UUID(value))
    except ValueError:
        raise Problem(f"Invalid {label}") from None
    if result == NIL:
        raise Problem(f"Empty {label}")
    return result


def optional_id(value: Any) -> str:
    return "" if value in (None, "", NIL) else uid(value)


def record(data: Any, where: str) -> Row:
    if not isinstance(data, dict) or not data or (data.get("status") == "error" and "id" not in data):
        raise Problem(f"{where}: expected a JSON object, got an empty or error response")
    return data


def rows(data: Any, where: str) -> list[Row]:
    if isinstance(data, dict):
        for key in ("data", "results", "items", "tasks"):
            if isinstance(data.get(key), list):
                data = data[key]
                break
    if not isinstance(data, list):
        raise Problem(f"{where}: expected a JSON array")
    return [record(item, where) for item in data]


def unique(items: Iterable[Row], label: str, key: str = "name") -> dict[str, Row]:
    result = {}
    for item in items:
        value = item.get(key)
        if not isinstance(value, str) or not value.strip():
            raise Problem(f"{label}: missing {key}")
        name = value.strip().casefold()
        if name in result:
            raise Problem(f"{label}: ambiguous {key} {value!r}; resolve duplicates first")
        result[name] = item
    return result


def text(value: Any) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, (str, int, float)):
        return str(value)
    raise Problem("Expected a scalar API option")


def api_url(value: str, target: bool) -> str:
    label = "RZ_TARGET_URL" if target else "RZ_SOURCE_URL"
    parsed = urlsplit(value.strip())
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.query or parsed.fragment or parsed.path.rstrip("/") not in ("", API_ROOT)
            or re.search(r"[\s\\]", value) or parsed.port == 0):
        raise Problem(f"{label} must be an HTTPS console URL, optionally ending in {API_ROOT}")
    if target:
        if parsed.hostname not in SAAS_HOSTS or parsed.port not in (None, 443):
            raise Problem("Select the SaaS region explicitly: https://console.runzero.com "
                          "or https://console-eu.runzero.com")
        return f"https://{parsed.hostname}{API_ROOT}"
    if parsed.hostname.rstrip(".") in SAAS_HOSTS:
        raise Problem("RZ_SOURCE_URL must be the self-hosted console, not SaaS")
    return f"https://{parsed.netloc.lower()}{API_ROOT}"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Console:
    base: str
    token: str = field(repr=False)
    opener: urllib.request.OpenerDirector = field(repr=False)
    account: bool = False
    org_id: str = ""
    writable: bool = False
    storage_host: str = ""

    @classmethod
    def connect(cls, target: bool, account: bool) -> Console:
        side = "TARGET" if target else "SOURCE"
        base = api_url(os.getenv(f"RZ_{side}_URL", ""), target)
        key = f"RZ_{side}_{'ACCOUNT' if account else 'ORG'}_TOKEN"
        token = os.getenv(key, "").strip()
        if not token.startswith("CT" if account else "OT") or not re.fullmatch(r"[\x21-\x7e]+", token):
            raise Problem(f"Set {key} to the appropriate API key")
        context = ssl.create_default_context()
        if not target and os.getenv("RZ_SOURCE_CA_BUNDLE"):
            context.load_verify_locations(cafile=os.environ["RZ_SOURCE_CA_BUNDLE"])
        opener = urllib.request.build_opener(NoRedirect, urllib.request.HTTPSHandler(context=context))
        return cls(base, token, opener, account,
                   storage_host=os.getenv("RZ_SOURCE_STORAGE_HOST", "").strip().lower())

    def open(self, path: str, *, method: str = "GET", params: Optional[Row] = None,
             body: Any = None, storage: bool = False, redirect: bool = False):
        if method != "GET" and (not self.writable or urlsplit(self.base).hostname not in SAAS_HOSTS):
            raise Problem("Refused a write outside the confirmed SaaS destination")
        label = "source storage" if storage else f"{method} {path}"
        headers = {"User-Agent": "runzero-onprem-migrate/1.0", "Accept-Encoding": "identity"}
        if storage:
            url = urljoin(self.base + "/", path)
            parsed = urlsplit(url)
            hosts = {urlsplit(self.base).netloc, self.storage_host}
            if (method != "GET" or parsed.scheme != "https" or not parsed.hostname
                    or parsed.username is not None or parsed.netloc.lower() not in hosts):
                raise Problem("Unapproved download URL. Check HTTPS and RZ_SOURCE_STORAGE_HOST")
        else:
            if not path.startswith("/") or ".." in path or "?" in path:
                raise Problem("Invalid API path")
            query = dict(params or {})
            if self.account and self.org_id:
                query["_oid"] = self.org_id
            url = self.base + path + ("?" + urlencode(query) if query else "")
            headers["Accept"] = "application/json"
            headers["Authorization"] = "Bearer " + self.token

        if isinstance(body, (list, dict)):
            body = json.dumps(body, allow_nan=False).encode()
            headers["Content-Type"] = "application/json"
        elif body is not None:
            headers["Content-Type"] = "application/octet-stream"
            headers["Content-Length"] = str(body.seek(0, os.SEEK_END))

        for attempt in range(6):
            if "Content-Length" in headers:
                body.seek(0)
            req = urllib.request.Request(url, data=body, headers=headers, method=method)
            wait = 2 ** attempt
            try:
                return self.opener.open(req, timeout=180)
            except urllib.error.HTTPError as exc:
                if redirect and exc.code in (301, 302, 303, 307, 308):
                    return exc
                exc.close()
                # A timeout or 5xx on a create does not mean the write failed.
                transient = exc.code == 429 or (method == "GET" and exc.code in (500, 502, 503, 504))
                retry_after = exc.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    wait = max(1, int(retry_after))
                if not transient or attempt == 5 or wait > 120:
                    hint = f", retry after {wait}s" if exc.code == 429 else ""
                    raise Problem(f"{label}: HTTP {exc.code}{hint}", exc.code) from None
            except (OSError, http.client.HTTPException) as exc:
                cause = getattr(exc, "reason", exc)
                if isinstance(cause, ssl.SSLError):
                    raise Problem(f"{label}: TLS failed; check hostname and CA trust") from None
                if method != "GET" or attempt == 5:
                    raise Problem(f"{label}: {type(cause).__name__}; check connectivity") from None
            print(f"  {label}: retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)
        raise Problem(f"{label}: retry limit reached")

    def request(self, path: str, **kwargs: Any) -> Any:
        with self.open(path, **kwargs) as response:
            try:
                return json.load(response)
            except (ValueError, UnicodeError):
                raise Problem(f"{path}: invalid JSON response") from None

    def get(self, path: str) -> Row:
        return record(self.request(path), path)

    def listing(self, path: str, **params: str) -> list[Row]:
        return rows(self.request(path, params=params), path)

    def write(self, method: str, path: str, body: Any, **params: str) -> Row:
        return record(self.request(path, method=method, body=body, params=params), path)

    def export(self, kind: str, fields: str) -> Iterator[Row]:
        path = f"/export/org/{kind}.jsonl"
        with self.open(path, params={"fields": fields}) as response:
            for number, line in enumerate(response, 1):
                if not line.strip():
                    continue
                try:
                    item = record(json.loads(line), path)
                except ValueError:
                    raise Problem(f"{path}: invalid JSONL at line {number}") from None
                uid(item.get("id"), f"{kind} export ID at line {number}")
                self.check_org(item)
                yield item

    def check_org(self, item: Row) -> None:
        if self.org_id and item.get("organization_id", self.org_id) != self.org_id:
            raise Problem("API returned data from a different organisation")


def capped_listing(api: Console, path: str) -> Iterator[Row]:
    seen = set()
    upper = None
    while True:
        page = api.listing(path, **({"search": f"created_at:<={upper}"} if upper else {}))
        for item in page:
            key = uid(item.get("id"), path)
            api.check_org(item)
            if key not in seen:
                seen.add(key)
                yield item
        if len(page) < 1000:
            return
        # Include the boundary second again so ties across pages aren't lost.
        oldest = min(int(item.get("created_at") or 0) for item in page)
        if oldest <= 0 or (upper is not None and oldest >= upper):
            raise Problem(f"{path}: pagination stalled at {oldest}; cannot guarantee complete history")
        upper = oldest


def tasks(api: Console) -> list[Row]:
    try:
        items = list(api.export("tasks", TASK_FIELDS))
    except Problem as exc:
        if exc.status not in (404, 405):
            raise
        print("  Task export unavailable; using overlapping date windows")
        items = list(capped_listing(api, "/org/tasks"))
    indexed = {}
    for item in items:
        if not item.get("type") or not item.get("status"):
            raise Problem("Incomplete task export")
        if not item.get("hidden"):
            indexed[uid(item.get("id"))] = item
    return list(indexed.values())


@dataclass
class Report:
    mode: str
    preview: bool
    scope: Row = field(default_factory=dict)
    counts: Counter = field(default_factory=Counter)
    organisations: dict[str, Row] = field(default_factory=dict)
    mappings: dict[str, dict[str, str]] = field(default_factory=dict)
    access: Row = field(default_factory=dict)
    schedules: list[Row] = field(default_factory=list)
    manual: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def review(self, message: str) -> None:
        self.manual.append(message)
        if len(self.manual) <= 15:
            print(f"  Review: {message}")

    def error(self, message: str) -> None:
        self.errors.append(message)
        print(f"  ERROR: {message}", file=sys.stderr)

    def save(self, path: Path) -> None:
        out = tempfile.NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False)
        tmp = Path(out.name)
        try:
            with out:
                json.dump(vars(self), out, indent=2, sort_keys=True)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
        print(f"Private report: {path}")


@contextmanager
def journal(directory: Path, identity: str, apply: bool) -> Iterator[sqlite3.Connection]:
    path = directory / "migration.sqlite3"
    existing = path.exists()
    if apply:
        if path.is_symlink():
            raise Problem("Refusing to follow a state file symlink")
        if not existing:
            os.close(os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600))
        location = str(path)
    else:
        location = path.as_uri() + "?mode=ro" if existing else ":memory:"
    with closing(sqlite3.connect(location, uri=not apply, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        if apply:
            # Keep an exclusive lock across commits, including during network calls.
            db.execute("PRAGMA locking_mode=EXCLUSIVE")
            db.execute("BEGIN EXCLUSIVE")
        if not existing:
            db.execute("CREATE TABLE scope (identity TEXT NOT NULL)")
            db.execute("INSERT INTO scope VALUES (?)", (identity,))
            db.execute("""CREATE TABLE transfers (
                kind TEXT, source TEXT, org TEXT, site TEXT, target TEXT, done INTEGER,
                PRIMARY KEY(kind, source))""")
        stored = db.execute("SELECT identity FROM scope").fetchone()
        if not stored or stored["identity"] != identity:
            raise Problem("State belongs to a different migration. Use a separate --state-dir")
        db.commit()
        yield db


@dataclass
class Transfer:
    db: sqlite3.Connection
    kind: str
    source: str
    org: str
    site: str

    def previous(self) -> Optional[sqlite3.Row]:
        row = self.db.execute("SELECT * FROM transfers WHERE kind=? AND source=?",
                              (self.kind, self.source)).fetchone()
        if row and (row["org"], row["site"]) != (self.org, self.site):
            raise Problem(f"{self.kind} {self.source} was mapped to a different destination")
        return row

    def save(self, target: str = "", done: bool = False) -> None:
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO transfers VALUES (?,?,?,?,?,?)",
                            (self.kind, self.source, self.org, self.site, target, int(done)))

    def resolve(self, remote: Optional[Row], retry: str) -> tuple[str, bool]:
        saved = self.previous()
        known = saved["target"] if saved else ""
        if remote:
            found = uid(remote.get("id"))
            if remote.get("site_id") != self.site or (known and known != found):
                raise Problem("Destination marker conflicts with the recorded task or site")
            known = found
        if saved and not known and retry != self.source:
            raise Problem("Unconfirmed submission. Check SaaS Tasks before considering "
                          f"--retry-unconfirmed {self.source}")
        return known, bool(saved and saved["done"])

    def submit(self, api: Console, path: str, body: Any, **params: str) -> Row:
        # A lost PUT response must not trigger a duplicate submission.
        self.save()
        try:
            item = api.write("PUT", path, body, **params)
        except Problem as exc:
            if exc.status in (400, 401, 403, 404, 405, 413, 422, 429):
                with self.db:
                    self.db.execute("DELETE FROM transfers WHERE kind=? AND source=?",
                                    (self.kind, self.source))
            raise
        self.save(uid(item.get("id"), "submitted task ID"))
        return item


@dataclass
class Org:
    source: Console
    target: Optional[Console]
    name: str
    sites: dict[str, str] = field(default_factory=dict)

    @property
    def target_id(self) -> str:
        return self.target.org_id if self.target else "planned:" + self.source.org_id


def discover(api: Console, all_orgs: bool) -> tuple[list[Row], str]:
    items = api.listing("/account/orgs") if all_orgs else [api.get("/org")]
    if not items:
        raise Problem(f"No organisations accessible on {api.base}")
    unique(items, "Organisations", "id")
    clients = {uid(item.get("client_id"), "account ID") for item in items}
    if len(clients) != 1:
        raise Problem("Expected organisations from exactly one account")
    for item in items:
        oid = uid(item.get("id"), "organisation ID")
        if api.org_id and oid != api.org_id:
            raise Problem("Organisation selection does not match the API response")
    return items, clients.pop() if all_orgs else items[0]["id"]


def parent_first(items: list[Row]) -> list[Row]:
    pending = {item["id"]: item for item in items}
    ordered = []
    while pending:
        ready = [o for o in pending.values() if optional_id(o.get("parent_id")) not in pending]
        if not ready:
            raise Problem("Cycle in the source organisation hierarchy")
        for item in ready:
            ordered.append(pending.pop(item["id"]))
    return ordered


def settings(org: Row) -> Row:
    keys = ["description", "cidr_private", "expiration_assets_stale",
            "expiration_assets_offline", "expiration_scans"]
    result = {}
    expiration = org.get("expiration_settings")
    if isinstance(expiration, dict):
        if expiration:
            result["expiration_settings"] = json.dumps(expiration, sort_keys=True)
    elif expiration is None:
        keys.extend(("expiration_integration_attributes", "expiration_vulnerabilities",
                     "keep_latest_integration_attributes"))
    else:
        raise Problem("Unexpected organisation expiration_settings format")
    for key in keys:
        if org.get(key) not in (None, ""):
            result[key] = text(org[key])
    return result


def check_link(db: sqlite3.Connection, kind: str, source: str, target: Optional[Row]) -> None:
    previous = db.execute("SELECT target FROM transfers WHERE kind=? AND source=?",
                          (kind, source)).fetchone()
    if previous and (not target or target["id"] != previous["target"]):
        raise Problem(f"Previously mapped {kind} {source} changed or disappeared; reconcile before continuing")


def scoped_org(api: Console, oid: str, created: bool = False) -> Console:
    scoped = replace(api, org_id=oid)
    for attempt in range(6):
        try:
            if scoped.get("/org").get("id") != oid:
                raise Problem("The console did not honour the requested organisation scope")
            return scoped
        except Problem as exc:
            if not created or exc.status != 404 or attempt == 5:
                raise
            time.sleep(2 ** attempt)
    raise Problem("Organisation is not visible on the target")


def prepare_sites(org: Org, created_org: bool, args: argparse.Namespace,
                  db: sqlite3.Connection, report: Report) -> None:
    source = unique(org.source.listing("/org/sites"), "Source sites")
    target = unique(org.target.listing("/org/sites"), "Target sites") if org.target else {}
    if created_org and org.target and not target:
        raise Problem("New organisation's default site not visible yet; retry this run")
    for key, item in source.items():
        org.source.check_org(item)
        sid = uid(item.get("id"), "site ID")
        existing = target.get(key)
        check_link(db, "site", sid, existing)
        body = {k: item[k] for k in ("description", "scope", "excludes", "subnets") if item.get(k)}
        if body.get("subnets") and not isinstance(body["subnets"], dict):
            raise Problem(f"Site {sid}: invalid subnets")
        if item.get("expiration_assets_stale"):
            report.review(f"Site {sid}: configure site-level retention manually")
        if existing and org.target:
            org.target.check_org(existing)
            tid = uid(existing.get("id"), "target site ID")
            if args.mode == "copy":
                if "subnets" in body:
                    body["subnets"] = {**(existing.get("subnets") or {}), **body["subnets"]}
                changes = {k: v for k, v in body.items() if existing.get(k) != v}
                if changes and (created_org or args.update_existing):
                    report.counts["sites_to_update"] += 1
                    if args.apply:
                        updated = org.target.write("PATCH", f"/org/sites/{tid}", changes)
                        if updated.get("id") != tid:
                            raise Problem(f"Could not verify updated site {tid}")
                elif changes:
                    report.review(f"Site {sid}: existing target differs ({', '.join(changes)}); "
                                  "review before using --update-existing")
        elif args.mode != "copy":
            report.error(f"Site {sid}: missing on target; run the copy pass first")
            continue
        else:
            report.counts["sites_to_create"] += 1
            tid = "planned:" + sid
            if args.apply and org.target:
                new_site = org.target.write("PUT", "/org/sites", {"name": item["name"], **body})
                org.target.check_org(new_site)
                tid = uid(new_site.get("id"), "created site ID")
        if tid in org.sites.values():
            raise Problem(f"Two source sites would share target {tid}")
        org.sites[sid] = tid
        if args.apply and args.mode == "copy":
            Transfer(db, "site", sid, org.target_id, tid).save(tid, True)
    report.mappings["sites"].update(org.sites)


def prepare_orgs(source: Console, target: Console, src: list[Row], dst: list[Row],
                 args: argparse.Namespace, db: sqlite3.Connection, report: Report) -> list[Org]:
    unique(src, "Source organisations")
    target_names = unique(dst, "Target organisations")
    mapping: dict[str, str] = {}
    report.mappings.update(organisations=mapping, sites={})
    orgs = []
    for item in parent_first(src):
        sid = item["id"]
        name = item["name"]
        if item.get("inactive") or item.get("demo"):
            report.review(f"Excluded inactive or demo organisation {sid}")
            continue
        parent = optional_id(item.get("parent_id")) if args.all_orgs else ""
        if parent and parent not in mapping:
            raise Problem(f"Organisation {sid}: unmapped parent; refusing to flatten hierarchy")
        existing = target_names.get(name.strip().casefold()) if args.all_orgs else dst[0]
        check_link(db, "organisation", sid, existing)
        creating = not existing
        src_api = scoped_org(source, sid)
        dst_api = None
        if existing:
            tid = uid(existing.get("id"))
            if existing.get("inactive") or existing.get("demo"):
                raise Problem(f"Target organisation {tid} is inactive or a demo")
            if args.all_orgs and optional_id(existing.get("parent_id")) != mapping.get(parent, ""):
                raise Problem(f"Organisation {name!r}: different parent on target")
            if bool(item.get("project")) != bool(existing.get("project")):
                raise Problem(f"Organisation {name!r}: project status differs on target")
            dst_api = scoped_org(target, tid)
            if args.mode == "copy":
                current = settings(existing)
                changes = {k: v for k, v in settings(item).items() if current.get(k) != v}
                if changes and args.update_existing:
                    report.counts["organisations_to_update"] += 1
                    if args.apply:
                        saved = dst_api.write("PATCH", "/org", changes)
                        if saved.get("id") != tid:
                            raise Problem(f"Could not verify updated organisation {tid}")
                        if any(settings(saved).get(k) != v for k, v in changes.items()):
                            report.review(f"Organisation {tid}: verify licence limits and retention settings")
                elif changes:
                    report.review(f"Organisation {sid}: existing settings differ ({', '.join(changes)}); "
                                  "review before using --update-existing")
        elif args.mode != "copy":
            report.error(f"Organisation {name!r} missing on target; run the copy pass first")
            continue
        else:
            report.counts["organisations_to_create"] += 1
            if args.apply:
                body = {"name": name, "project": bool(item.get("project")), **settings(item)}
                if parent:
                    body["parent_id"] = mapping[parent]
                saved = target.write("PUT", "/account/orgs", body)
                if optional_id(saved.get("parent_id")) != mapping.get(parent, ""):
                    raise Problem(f"Could not verify parent of new organisation {name!r}")
                dst_api = scoped_org(target, uid(saved.get("id")), created=True)
                if any(settings(saved).get(k) != v for k, v in settings(item).items()):
                    report.review(f"Organisation {sid}: check target retention limits")
        org = Org(src_api, dst_api, name)
        print(f"Organisation {name!r}: {sid} -> {org.target_id}")
        mapping[sid] = org.target_id
        if args.apply and args.mode == "copy":
            Transfer(db, "organisation", sid, org.target_id, "").save(org.target_id, True)
        prepare_sites(org, creating, args, db, report)
        orgs.append(org)
    if not orgs:
        raise Problem("No organisations are ready to migrate")
    return orgs


def optional_items(api: Console, path: str, report: Report) -> Optional[list[Row]]:
    try:
        if path == "/account/tasks/templates":
            return list(capped_listing(api, path))
        return api.listing(path)
    except Problem as exc:
        if exc.status not in (403, 404, 405):
            raise
        report.review(f"{api.base}: {exc}; check console version, licence and permissions")
        return None


def access_profile(item: Row, org_map: Optional[dict[str, str]]) -> Row:
    profile = {k: item[k] for k in ("client_admin", "org_default_role", "expires_at") if k in item}
    for field_name in ("org_roles", "effective_access"):
        raw = item.get(field_name) or {}
        if isinstance(raw, list):
            raw = {role["organization_id"]: role["role_name"] for role in raw}
        if not isinstance(raw, dict):
            raise Problem(f"Invalid {field_name} in access response")
        profile[field_name] = {
            org_map.get(key, "unmapped:" + key) if org_map is not None else key: role
            for key, role in raw.items()
        }
    profile["groups"] = sorted(group["name"] for group in item.get("groups") or [])
    return profile


def compare_access(source: Console, target: Console, report: Report) -> dict[str, str]:
    for kind, key in (("users", "email"), ("groups", "name")):
        path = f"/account/{kind}"
        left = optional_items(source, path, report)
        right = optional_items(target, path, report)
        if left is None or right is None:
            continue
        expected = {k: access_profile(row, report.mappings["organisations"])
                    for k, row in unique(left, path, key).items()}
        actual = {k: access_profile(row, None) for k, row in unique(right, path, key).items()}
        report.access[kind] = {
            k: {"expected": expected.get(k), "current": actual.get(k)}
            for k in expected.keys() | actual.keys() if expected.get(k) != actual.get(k)
        }
        report.counts[f"{kind}_to_reconcile"] = len(report.access[kind])
    names = {}
    for side, api in (("source", source), ("target", target)):
        mappings = optional_items(api, "/account/sso/groups", report)
        if mappings is not None:
            report.access[f"{side}_sso_groups"] = sorted({m["group_name"] for m in mappings})
        credentials = optional_items(api, "/account/credentials", report)
        if credentials is not None:
            report.access[f"{side}_credential_names"] = [
                {"name": c["name"], "type": c["type"]} for c in credentials
            ]
            if side == "source":
                names = {c["id"]: c["name"] for c in credentials}
    return names


def ownership_types(source: Console, target: Console, create: bool,
                    report: Report) -> dict[str, str]:
    path = "/account/assets/ownership-types"
    left = optional_items(source, path, report)
    right = optional_items(target, path, report)
    if left is None or right is None:
        return {}
    src = unique(left, "Source ownership types")
    dst = unique(right, "Target ownership types")
    missing = [
        {key: row[key] for key in ("name", "reference", "order", "hidden") if key in row}
        for name, row in src.items() if name not in dst and optional_id(row.get("id"))
    ]
    if missing and create:
        report.counts["ownership_types_to_create"] += len(missing)
        if not report.preview:
            result = rows(target.request(path, method="POST", body=missing), path)
            dst = unique(result, "Updated ownership types")
    # The owners PATCH replaces the entire set, but exports omit hidden types.
    if any(t.get("hidden") for t in dst.values()):
        report.review("Hidden ownership types on target: review assignments manually to avoid data loss")
        return {}
    mapping = {}
    for name, row in src.items():
        if not optional_id(row.get("id")):
            continue
        other = dst.get(name)
        if (other and optional_id(other.get("id"))
                and row.get("reference", 0) == other.get("reference", 0)):
            mapping[row["id"]] = other["id"]
        elif not report.preview:
            report.review(f"Ownership type {name!r} not mapped; verify reference type")
    return mapping


def translated_permissions(item: Row, mapping: dict[str, str], template: bool) -> Row:
    field_name = "acl" if template else "organizationIds"
    acl = item.get(field_name)
    if item.get("global") is True and not acl:
        return {"global": True}
    if item.get("global") is not False or not acl:
        raise Problem("Missing or contradictory sharing scope; refusing global fallback")
    if not isinstance(acl, dict if template else list) or any(k not in mapping for k in acl):
        raise Problem("Not all organisation permissions can be mapped")
    if template:
        if not all(isinstance(v, str) for v in acl.values()) or not any(v not in ("", "none") for v in acl.values()):
            raise Problem("Invalid template permissions")
        return {"global": False, "acl": {mapping[k]: v for k, v in acl.items()}}
    return {"global": False, "organizationIds": sorted(mapping[k] for k in acl)}


def portable_params(item: Row) -> dict[str, str]:
    params = item.get("params")
    if not isinstance(params, dict):
        raise Problem("Task parameters missing")
    return {k: text(v) for k, v in params.items()
            if k in PORTABLE_PARAMS and v not in (None, "[redacted]")}


def template_params(item: Row) -> dict[str, str]:
    params = portable_params(item)
    # Template writes read "tos", whereas the stored template calls it "max-tos".
    for stored, sent in (("max-tos", "tos"), ("network-disruption-action", "network-disruption-action")):
        if item["params"].get(stored) not in (None, "[redacted]"):
            params[sent] = text(item["params"][stored])
    return params


def definitions(source: Console, target: Console, template: bool, create: bool,
                report: Report) -> dict[str, str]:
    kind = "templates" if template else "custom_integrations"
    path = "/account/tasks/templates" if template else "/account/custom-integrations"
    left = optional_items(source, path, report)
    right = optional_items(target, path, report)
    if left is None or right is None:
        return {}
    src = unique(left, "Source " + kind)
    dst = unique(right, "Target " + kind)
    org_map = report.mappings["organisations"]
    target_ids = {v: v for v in org_map.values()}
    mapping = {}
    for name, item in src.items():
        sid = uid(item.get("id"))
        try:
            permissions = translated_permissions(item, org_map, template)
            if permissions["global"] and report.scope.get("unrelated_target_orgs"):
                # Global access must not expand to unrelated SaaS organisations.
                permissions = ({"global": False, "acl": {oid: "user" for oid in target_ids}}
                               if template else {"global": False, "organizationIds": sorted(target_ids)})
                report.review(f"{kind} {sid}: restricted global sharing to migrated organisations")
            body = {"name": item["name"], "description": item.get("description") or "", **permissions}
            if template:
                owner = org_map.get(item.get("organization_id"))
                if not owner:
                    raise Problem("Template's owning organisation is not mapped")
                params = template_params(item)
                if not params:
                    raise Problem("No portable template settings")
                body.update(organization_id=owner, params=params, grace_period=item.get("grace_period", 0))
                if any(v and k not in params and k != "max-tos" for k, v in item["params"].items()):
                    report.review(f"Template {sid}: review omitted credential or console-specific options")
            elif item.get("icon"):
                body["icon"] = item["icon"]

            saved = dst.get(name)
            if not saved:
                if not create:
                    raise Problem("Missing on target; run the copy pass first")
                report.counts[kind + "_to_create"] += 1
                if not template:
                    report.review(f"Custom integration {item['name']!r}: restore Starlark script manually")
                if report.preview:
                    mapping[sid] = "planned:" + sid
                    continue
                saved = target.write("POST", path, body)
            if translated_permissions(saved, target_ids, template) != permissions:
                raise Problem("Target sharing scope differs; not linking this definition")
            if template:
                actual = template_params(saved)
                if (saved.get("organization_id") != body["organization_id"]
                        or any(actual.get(k) != v for k, v in body["params"].items())):
                    raise Problem("Target template owner or options differ; review before linking")
            mapping[sid] = uid(saved.get("id"))
        except Problem as exc:
            report.error(f"{kind} {sid}: {exc}")
    return mapping


def visible_integrations(org: Org, report: Report) -> dict[str, str]:
    path = "/org/custom-integrations"
    source = optional_items(org.source, path, report)
    if not source or not org.target:
        return {}
    target = optional_items(org.target, path, report)
    if not target:
        return {}
    by_name = unique(target, "Visible target integrations")
    return {uid(row.get("id")): uid(by_name[name].get("id"))
            for name, row in unique(source, "Visible source integrations").items() if name in by_name}


def copy_download(response: Any, out: BinaryIO) -> None:
    shutil.copyfileobj(response, out, length=1024 * 1024)
    length = response.headers.get("Content-Length")
    if not out.tell() or (length is not None and int(length) != out.tell()):
        raise Problem("Empty or incomplete archive download")
    out.seek(0)


def download(source: Console, task_id: str, out: BinaryIO) -> None:
    path = f"/org/tasks/{task_id}/data"
    with source.open(path, redirect=True) as response:
        if response.status == 200:
            copy_download(response, out)
            prefix = out.read(65537)
            out.seek(0)
            if len(prefix) > 65536 or not prefix.lstrip().startswith(b"{"):
                return
            try:
                obj = json.loads(prefix)
            except ValueError:
                return  # Multiple JSONL records are validated individually below.
            if not isinstance(obj, dict) or "type" in obj:
                return
            url = obj.get("url")
        else:
            url = response.headers.get("Location")
    if not isinstance(url, str) or not url:
        raise Problem("Missing temporary task data URL")
    # Signed storage URLs must not receive the console token.
    with source.open(url, storage=True) as response:
        out.seek(0)
        out.truncate()
        copy_download(response, out)


def custom_id(task: Row) -> str:
    params = task.get("params") or {}
    if not isinstance(params, dict):
        raise Problem("Invalid task parameters")
    ids = {optional_id(task.get("custom_integration_id")), *(optional_id(params.get(k)) for k in CUSTOM_KEYS)}
    ids.discard("")
    if len(ids) > 1:
        raise Problem("Conflicting custom integration IDs")
    return ids.pop() if ids else ""


def rewrite_archive(raw: BinaryIO, out: BinaryIO, task: Row, integrations: dict[str, str]) -> None:
    source_id = custom_id(task)
    is_custom = str(task.get("source_id")) == "-1"
    compressed = raw.read(2) == b"\x1f\x8b"
    raw.seek(0)
    stream = gzip.GzipFile(fileobj=raw, mode="rb") if compressed else nullcontext(raw)
    count = 0
    with stream as reader, gzip.GzipFile(fileobj=out, mode="wb", compresslevel=3) as writer:
        for line_number, line in enumerate(reader, 1):
            if not line.strip():
                continue
            try:
                obj = record(json.loads(line), "Archive")
            except ValueError:
                raise Problem(f"Invalid archive JSONL at line {line_number}") from None
            kind = obj.get("type")
            if not isinstance(kind, str) or not kind:
                raise Problem(f"Missing record type at archive line {line_number}")
            if kind == "config":
                count += 1
                current = custom_id(obj)
                if source_id and current and current != source_id:
                    raise Problem("Conflicting integration IDs in archive")
                source_id = source_id or current
                params = portable_params(obj) if obj.get("params") else {}
                if source_id:
                    if source_id not in integrations:
                        raise Problem(f"Custom integration {source_id} is not mapped for this organisation")
                    params.update({key: integrations[source_id] for key in CUSTOM_KEYS})
                obj = {k: v for k, v in obj.items() if k in CONFIG_FIELDS}
                obj["params"] = params
            elif kind == "result":
                count += 1
                info = obj.get("info") or {}
                if not isinstance(info, dict):
                    raise Problem(f"Invalid result info at archive line {line_number}")
                current = optional_id(info.get("_custom-integration-id"))
                if not current and obj.get("probe") not in ("custom", "custom-integration"):
                    writer.write(line.rstrip(b"\r\n") + b"\n")
                    continue
                if current and source_id and current != source_id:
                    raise Problem("Multiple custom integrations in one archive; review manually")
                source_id = source_id or current
                if not source_id or source_id not in integrations:
                    raise Problem("Custom result has no mapped target integration")
                # Large imports are processed in batches, before config is applied.
                info["_custom-integration-id"] = integrations[source_id]
                obj["info"] = info
            else:
                writer.write(line.rstrip(b"\r\n") + b"\n")
                continue
            writer.write(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode() + b"\n")
    if not count:
        raise Problem("No runZero config or result records in this archive")
    if (is_custom or source_id) and source_id not in integrations:
        raise Problem("Could not resolve the custom integration for this archive")
    out.seek(0)


@contextmanager
def archive(source: Console, task: Row, integrations: dict[str, str]) -> Iterator[BinaryIO]:
    task_id = uid(task.get("id"))
    if str(task.get("source_id")) == "-1" and not custom_id(task):
        detail = source.get(f"/org/tasks/{task_id}")
        source.check_org(detail)
        if detail.get("id") != task_id:
            raise Problem("Unexpected source task ID")
        task = {**task, "custom_integration_id": custom_id(detail)}
    with tempfile.TemporaryFile() as prepared:
        with tempfile.TemporaryFile() as raw:
            download(source, task_id, raw)
            try:
                rewrite_archive(raw, prepared, task, integrations)
            except (EOFError, gzip.BadGzipFile, zlib.error):
                raise Problem("Invalid or truncated gzip archive") from None
        yield prepared


def marker(oid: str, task_id: str) -> str:
    return f"rz-onprem:{oid}:{task_id}"


def description(oid: str, task: Row) -> str:
    return (marker(oid, task["id"]) + " " + (task.get("description") or ""))[:1024].strip()


def marked_tasks(org: Org, target_tasks: list[Row], kind: str) -> dict[str, Row]:
    prefix = marker(org.source.org_id, "")
    found = {}
    for task in target_tasks:
        desc = task.get("description") or ""
        if task["type"] != kind or not desc.startswith(prefix):
            continue
        if kind == "scan" and not task.get("recur"):
            continue
        key = uid(desc.split()[0][len(prefix):], "migration marker")
        if key in found:
            raise Problem(f"Multiple SaaS tasks claim source task {key}")
        found[key] = task
    return found


def wait_for_import(api: Console, task_id: str, site: str, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    delay = 1
    while True:
        try:
            task = api.get(f"/org/tasks/{task_id}")
        except Problem as exc:
            if exc.status != 404:  # A new task can briefly lag on the read replica.
                raise
        else:
            api.check_org(task)
            if task.get("id") != task_id or task.get("site_id") != site or task.get("type") != "import":
                raise Problem(f"Import {task_id} did not match the expected task and site")
            status = task.get("status")
            if status == "processed":
                return
            if status not in ("new", "allocated", "queued", "processing", "pending", "active", "scanned"):
                raise Problem(f"Import {task_id} has status {status!r}; check SaaS Tasks")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise Problem(f"Timed out waiting for import {task_id}; resume with the same state directory")
        time.sleep(min(delay, remaining))
        delay = min(delay * 2, 20)


def migrate_history(org: Org, source_tasks: list[Row], target_tasks: list[Row],
                    integrations: dict[str, str], args: argparse.Namespace,
                    db: sqlite3.Connection, report: Report) -> bool:
    eligible = [t for t in source_tasks if t["status"] == "processed"
                and t["type"] in ARCHIVE_TYPES and not t.get("recur")]
    if any(not isinstance(t.get("created_at"), int) for t in eligible):
        raise Problem("Missing creation timestamps; cannot safely order task history")
    eligible.sort(key=lambda t: (t["created_at"], t["id"]))
    remote = marked_tasks(org, target_tasks, "import")
    omitted = {row["source"] for row in db.execute(
        "SELECT source FROM transfers WHERE kind='omitted' AND org=?", (org.target_id,))}
    report.counts["eligible_archives"] += len(eligible)
    print(f"  {len(eligible)} visible processed archives, oldest first")
    attempted = 0
    blocked = set()
    for task in eligible:
        task_id = task["id"]
        if task_id in omitted or task_id in args.exclude_task:
            if task_id in remote or db.execute(
                    "SELECT 1 FROM transfers WHERE kind='import' AND source=?", (task_id,)).fetchone():
                raise Problem(f"Cannot exclude already submitted task {task_id}; reconcile it in SaaS")
            if args.apply and task_id not in omitted:
                Transfer(db, "omitted", task_id, org.target_id, "").save(done=True)
            report.counts["excluded_archives"] += 1
            report.review(f"Source task {task_id} explicitly excluded from history")
            continue
        site = org.sites.get(task.get("site_id", ""))
        if not site:
            report.error(f"Task {task_id} has no mapped site")
            blocked.add("")
            continue
        if site in blocked:
            report.counts["deferred_archives"] += 1
            continue
        transfer = Transfer(db, "import", task_id, org.target_id, site)
        previous = remote.get(task_id)
        try:
            target_id, done = transfer.resolve(previous, args.retry_unconfirmed)
            if done and not previous:
                report.review(f"Completed import {target_id} absent from export; not duplicating it")
                report.counts["previously_processed"] += 1
                continue
            if previous and previous["status"] == "processed":
                if args.apply and not done:
                    transfer.save(target_id, True)
                report.counts["previously_processed"] += 1
                continue
            if args.mode == "metadata":
                raise Problem("Not processed on SaaS; resume the copy pass before metadata")
            if not target_id:
                if args.max_imports and attempted >= args.max_imports:
                    report.counts["deferred_archives"] += 1
                    blocked.add(site)
                    continue
                attempted += 1
                report.counts["archives_to_upload"] += 1
                cid = custom_id(task)
                if cid and cid not in integrations:
                    raise Problem(f"No matching custom integration {cid}")
                if args.apply or args.check_downloads:
                    with archive(org.source, task, integrations) as data:
                        report.counts["archives_validated"] += 1
                        if org.target and args.apply:
                            imported = transfer.submit(
                                org.target, f"/org/sites/{site}/import", data,
                                name=task.get("name") or "Scan Import",
                                description=description(org.source.org_id, task),
                            )
                            target_id = uid(imported["id"])
            elif not args.apply:
                report.counts["imports_to_resume"] += 1
            if org.target and args.apply:
                print(f"  Waiting for {task_id} -> {target_id}", flush=True)
                wait_for_import(org.target, target_id, site, args.wait_seconds)
                transfer.save(target_id, True)
                report.counts["processed_this_run"] += 1
        except Problem as exc:
            report.error(f"Task {task_id}: {exc}")
            # Do not let later data get ahead of a failed import on this site.
            blocked.add(site)
    if args.apply:
        pending = db.execute("SELECT source FROM transfers WHERE kind='import' AND org=? AND done=0",
                             (org.target_id,)).fetchall()
        if pending and not blocked:
            report.error(f"Outstanding import for {pending[0]['source']} not found in the source history")
            return False
    return not blocked


def asset_keys(asset: Row) -> tuple[set[str], set[str]]:
    ips, macs = set(), set()
    for field_name in ("addresses", "addresses_extra"):
        for address in asset.get(field_name) or []:
            try:
                ip = ipaddress.ip_address(str(address).strip())
            except ValueError:
                continue
            if not (ip.is_loopback or ip.is_multicast or ip.is_unspecified or ip.is_link_local):
                ips.add("ip:" + str(ip))
    for value in asset.get("macs") or []:
        mac = re.sub(r"[-:.]", "", str(value)).lower()
        if re.fullmatch(r"[0-9a-f]{12}", mac) and mac not in ("0" * 12, "f" * 12):
            macs.add("mac:" + mac)
    return ips, macs


def criticality(asset: Row) -> str:
    levels = ("unset", "none", "low", "medium", "high", "critical")
    rank = asset.get("criticality_rank")
    if isinstance(rank, int) and 0 <= rank < len(levels):
        return levels[rank]
    value = (asset.get("criticality") or "unset").lower()
    if value not in levels:
        raise Problem(f"Unknown criticality on asset {asset['id']}")
    return value


def owners(asset: Row) -> dict[str, str]:
    result = {}
    for entry in rows(asset.get("ownership") or [], "Asset ownership"):
        key = optional_id(entry.get("id"))
        if key and entry.get("name"):
            result[key] = entry["name"]
    return result


def asset_changes(source: Row, target: Row, owner_map: dict[str, str], report: Report) -> Row:
    changes: Row = {}
    tag_changes = []
    for key, value in (source.get("tags") or {}).items():
        current = target.get("tags") or {}
        if key in current:
            if current[key] != value:
                report.review(f"Asset {source['id']}: kept conflicting SaaS tag")
            continue
        # The API treats a leading minus as deletion and whitespace as a new tag.
        if (not re.fullmatch(r"[a-zA-Z0-9+._:/][a-zA-Z0-9+._:/-]*", key)
                or not isinstance(value, str) or re.search(r'[\s"]', value)):
            report.review(f"Asset {source['id']}: tag cannot be safely encoded")
            continue
        tag_changes.append(f"{key}={value}" if value else key)
    if tag_changes:
        changes["tags"] = {"tags": " ".join(tag_changes)}

    comment = source.get("comments")
    if comment and comment != target.get("comments"):
        if target.get("comments"):
            report.review(f"Asset {source['id']}: kept existing SaaS comment")
        else:
            changes["comments"] = {"comments": comment}
    level = criticality(source)
    if level not in ("unset", criticality(target)):
        if criticality(target) != "unset":
            report.review(f"Asset {source['id']}: kept existing SaaS criticality")
        else:
            changes["criticality"] = {"criticality": level}

    current_owners = owners(target)
    combined = current_owners.copy()
    for key, value in owners(source).items():
        mapped = owner_map.get(key)
        if not mapped or (mapped in combined and combined[mapped] != value):
            report.review(f"Asset {source['id']}: ownership {key} needs manual review")
        else:
            combined[mapped] = value
    if combined != current_owners:
        changes["owners"] = {"ownerships": [
            {"ownership_type_id": k, "owner": v} for k, v in combined.items()
        ]}
    return changes


def verify_metadata(api: Console, expected: dict[str, Row], report: Report) -> None:
    # A later PATCH can overwrite an earlier one before the read replica catches up.
    for delay in (0, 2, 5):
        if not expected:
            return
        if delay:
            time.sleep(delay)
        fields = "id,organization_id,tags,comments,criticality,criticality_rank,ownership"
        for item in api.export("assets", fields):
            wanted = expected.get(item["id"])
            if not wanted:
                continue
            if "tags" in wanted:
                tags = item.get("tags") or {}
                if any(tags.get(k) != v for k, v in wanted["tags"].items()):
                    continue
            if "comments" in wanted and item.get("comments") != wanted["comments"]:
                continue
            if "criticality" in wanted and criticality(item) != wanted["criticality"]:
                continue
            if "owners" in wanted and owners(item) != wanted["owners"]:
                continue
            del expected[item["id"]]
            report.counts["assets_verified"] += 1
    for asset_id in expected:
        report.error(f"Asset {asset_id}: SaaS metadata not verified; review and rerun --metadata-only")


def migrate_metadata(org: Org, owner_map: dict[str, str], report: Report) -> None:
    # Unannotated assets can also make a match ambiguous.
    index: dict[tuple[str, str], str] = {}
    annotated: dict[str, tuple[Row, set[str]]] = {}
    matched: dict[str, Row] = {}
    ambiguous = set()
    for asset in org.source.export("assets", ASSET_FIELDS):
        report.counts["source_assets"] += 1
        sid = asset["id"]
        site = org.sites.get(asset.get("site_id", ""))
        ips, macs = asset_keys(asset)
        if site:
            for key in ips | macs:
                prior = index.setdefault((site, key), sid)
                if prior != sid:
                    index[site, key] = ""
                    ambiguous.update((prior, sid))
        if asset.get("tags") or asset.get("comments") or criticality(asset) != "unset" or owners(asset):
            annotated[sid] = (asset, macs)

    report.counts["annotated_assets"] += len(annotated)
    if not org.target:
        return
    for asset in org.target.export("assets", ASSET_FIELDS):
        report.counts["target_assets"] += 1
        site = asset.get("site_id")
        ips, macs = asset_keys(asset)
        hits = {index[site, key] for key in ips | macs if (site, key) in index}
        if len(hits) != 1:
            ambiguous.update(hits)
            continue
        sid = hits.pop()
        if sid not in annotated:
            continue
        source_macs = annotated[sid][1]
        if sid in matched or (source_macs and macs and source_macs.isdisjoint(macs)):
            ambiguous.add(sid)
        else:
            matched[sid] = asset

    expected: dict[str, Row] = {}
    for sid, (item, _) in annotated.items():
        if sid not in matched or sid in ambiguous:
            reason = "ambiguous" if sid in ambiguous else "unmatched"
            report.counts[reason + "_assets"] += 1
            if not report.preview:
                report.review(f"Asset {sid}: {reason}, no metadata applied")
            continue
        other = matched[sid]
        report.counts["matched_assets"] += 1
        for kind, payload in asset_changes(item, other, owner_map, report).items():
            report.counts[kind + "_to_apply"] += 1
            if not report.preview:
                try:
                    saved = org.target.write("PATCH", f"/org/assets/{other['id']}/{kind}", payload)
                    if saved.get("id") != other["id"]:
                        raise Problem("Unexpected asset ID in response")
                    wanted = expected.setdefault(other["id"], {})
                    if kind == "tags":
                        tags = {**(other.get("tags") or {})}
                        for change in payload["tags"].split():
                            name, _, value = change.partition("=")
                            tags[name] = value
                        wanted["tags"] = tags
                    elif kind == "owners":
                        wanted["owners"] = {v["ownership_type_id"]: v["owner"] for v in payload["ownerships"]}
                    else:
                        wanted[kind] = payload[kind]
                    report.counts[kind + "_accepted"] += 1
                except Problem as exc:
                    report.error(f"Asset {sid} ({kind}): {exc}")
    verify_metadata(org.target, expected, report)


def connector(task: Row) -> bool:
    params = task.get("params") or {}
    return (task["type"] == "connector" or str(task.get("source_id")) not in ("0", "1")
            or bool(custom_id(task))
            or any(str(params.get(k)).lower() == "true"
                   for k in ("explorer-mode", "connector-explorer-mode")))


def stage_options(task: Row, site: str, explorers: list[Row], templates: dict[str, str],
                  source_org: str) -> dict[str, str]:
    if (task.get("type") != "scan" or not task.get("recur") or connector(task)
            or task.get("status") not in ("active", "paused")):
        raise Problem("Not a reusable recurring scan")
    if not site or not task.get("name") or not task.get("agent_name") or not optional_id(task.get("agent_id")):
        raise Problem("Missing site, task name or source Explorer")
    if optional_id(task.get("explorer_group_id")) or optional_id(task.get("hosted_zone_id")):
        raise Problem("Explorer groups and hosted zones require manual assignment")
    matches = [e for e in explorers if e.get("name") == task["agent_name"]]
    if (len(matches) != 1 or matches[0].get("connected") is not True or matches[0].get("inactive")
            or matches[0].get("site_id") not in (site, NIL)):
        raise Problem("Need exactly one connected, same-name Explorer eligible for this site")
    frequency = task.get("recur_frequency") or ""
    if re.split("[,;]", frequency)[0] not in (
            "n_minutes", "hourly", "n_hours", "daily", "weekly", "monthly", "nth_weekday"):
        raise Problem("Unsupported or continuous schedule")
    start = max(int(task.get("recur_next") or 0), int(task.get("start_time") or 0))
    start -= start % 60  # The console stores scan starts to the minute.
    if start < time.time() + 3600:
        raise Problem("No original future start at least one hour away; recreate manually")
    options = portable_params(task)
    if not options.get("targets", "").strip() or not options.get("probes", "").strip():
        raise Problem("Missing explicit source scope or options; refusing site defaults")
    if any((task.get("params") or {}).get(k) for k in ("credential-id", "credentials", "credentialsEncrypted")):
        raise Problem("Credential-bound task needs manual review")
    template = optional_id(task.get("template_id"))
    if template:
        if template not in templates:
            raise Problem("Linked template not mapped")
        options["scan-template"] = templates[template]
    options.update({
        "scan-name": task["name"], "scan-description": description(source_org, task),
        "explorer": uid(matches[0].get("id")), "scan-frequency": frequency,
        "scan-start": str(start), "scan-grace-period": str(task.get("grace_period") or 0),
    })
    return options


def pause_and_verify(api: Console, task_id: str, site: str) -> Row:
    path = f"/org/tasks/{task_id}"
    for attempt in range(6):
        try:
            paused = api.write("PATCH", path, {"status": "paused"})
            api.check_org(paused)
            if (paused.get("id") != task_id or paused.get("site_id") != site
                    or paused.get("recur") is not True or paused.get("status") != "paused"):
                raise Problem("SaaS did not confirm a paused recurring task")
            return paused
        except Problem as exc:
            if attempt == 5 or exc.status not in (0, 404, 500, 502, 503, 504):
                raise
            time.sleep(2 ** attempt)
    raise Problem("Could not verify pause")


def recover_pauses(target: Console, src: list[Row], dst: list[Row], args: argparse.Namespace,
                   db: sqlite3.Connection, report: Report) -> None:
    # Recovery must work even if the original schedule was removed or changed.
    pending = db.execute("SELECT * FROM transfers WHERE kind='schedule' AND done=0").fetchall()
    for row in pending:
        sid = row["source"]
        warning = f"URGENT: check SaaS Tasks for schedule {sid} -> {row['target'] or 'unknown'}"
        if args.mode != "schedules" or not args.apply:
            raise Problem(f"{warning}; unresolved pause, review and resume --stage-schedules")
        if row["org"] not in {o["id"] for o in dst}:
            raise Problem(f"{warning}; target organisation not accessible")
        try:
            api = scoped_org(target, row["org"])
            markers = {marker(o["id"], sid) for o in src}
            candidates = [api.get(f"/org/tasks/{uid(row['target'])}")] if row["target"] else tasks(api)
            matches = [t for t in candidates if t.get("type") == "scan" and t.get("recur")
                       and (t.get("description") or "").partition(" ")[0] in markers]
            if not matches and not row["target"] and sid == args.retry_unconfirmed:
                continue
            if len(matches) != 1 or matches[0].get("site_id") != row["site"]:
                raise Problem("Cannot uniquely identify the pending schedule")
            match = matches[0]
            api.check_org(match)
            tid = uid(match.get("id"))
            if row["target"] and tid != row["target"]:
                raise Problem("Target task ID changed")
            if match.get("status") != "paused":
                pause_and_verify(api, tid, row["site"])
            Transfer(db, "schedule", sid, row["org"], row["site"]).save(tid, True)
            report.counts["pauses_recovered"] += 1
        except Problem as exc:
            raise Problem(f"{warning}; {exc}") from exc


def schedules(org: Org, source_tasks: list[Row], target_tasks: list[Row],
              templates: dict[str, str], credentials: dict[str, str], args: argparse.Namespace,
              db: sqlite3.Connection, report: Report) -> None:
    recurring = [t for t in source_tasks if t.get("recur") and t["type"] in ARCHIVE_TYPES]
    if not recurring:
        return
    stage = args.mode == "schedules"
    target = org.target
    source_explorers = org.source.listing("/org/explorers") if stage else []
    explorers = target.listing("/org/explorers") if target and stage else []
    existing = marked_tasks(org, target_tasks, "scan")
    names = {(t.get("site_id"), (t.get("name") or "").casefold()) for t in target_tasks if t.get("recur")}
    for item in recurring:
        sid = item["id"]
        site = org.sites.get(item.get("site_id", ""), "")
        entry = {k: item.get(k) for k in (
            "name", "id", "site_id", "type", "status", "source_id", "agent_name",
            "recur_frequency", "start_time", "recur_next", "template_id", "grace_period",
        )}
        entry.update(organisation=org.name, target_site_id=site)
        report.schedules.append(entry)
        try:
            detail = org.source.get(f"/org/tasks/{sid}")
            org.source.check_org(detail)
            if detail.get("id") != sid or detail.get("site_id") != item.get("site_id"):
                raise Problem("Source task changed; review before migrating")
            params = detail.get("params") or {}
            if connector(detail) or detail["type"] != "scan":
                entry["credential_name"] = credentials.get(params.get("credential-id", ""))
                entry["custom_integration_id"] = custom_id(detail)
                entry["action"] = "Recreate integration or non-scan schedule manually"
                report.counts["manual_schedules"] += 1
                continue
            if not stage:
                entry["action"] = "Review in the separate --stage-schedules pass"
                report.counts["scan_schedules_for_review"] += 1
                continue
            if not target or not site:
                raise Problem("Target organisation or site missing")
            transfer = Transfer(db, "schedule", sid, org.target_id, site)
            prior = existing.get(sid)
            target_id, _ = transfer.resolve(prior, args.retry_unconfirmed)
            if target_id:
                entry.update(action="Already mapped; left unchanged", target_task_id=target_id)
                report.counts["schedules_unchanged"] += 1
                if not prior or prior["status"] != "paused":
                    report.review(f"Schedule {target_id}: mapped but not confirmed paused; check SaaS Tasks")
                continue
            if [e["id"] for e in source_explorers if e.get("name") == detail.get("agent_name")] != [detail.get("agent_id")]:
                raise Problem("Source Explorer name is missing or ambiguous")
            key = site, (detail.get("name") or "").casefold()
            if key in names:
                raise Problem("Same-name schedule already exists at this site; review manually")
            options = stage_options(detail, site, explorers, templates, org.source.org_id)
            names.add(key)
            if not args.apply:
                entry["action"] = "Would stage and pause; review options and credentials before enabling"
                report.counts["schedules_to_stage"] += 1
                continue
        except Problem as exc:
            entry["action"] = str(exc)
            report.review(f"Schedule {sid}: {exc}")
            report.counts["manual_schedules"] += 1
            continue

        # The API has no create-paused option. Pause before any other API call.
        try:
            created = transfer.submit(target, f"/org/sites/{site}/scan", options)
            target_id = uid(created["id"])
            entry["target_task_id"] = target_id
            paused = pause_and_verify(target, target_id, site)
            transfer.save(target_id, True)
        except (Problem, OSError, sqlite3.Error, http.client.HTTPException) as exc:
            entry["action"] = "URGENT: verify pause in SaaS"
            raise Problem(f"URGENT: check SaaS Tasks now. Schedule {sid} -> {target_id or 'unknown'} "
                          f"may be active ({exc}). Stopping schedule staging") from exc
        entry["action"] = "Paused; review options, credentials and timing before enabling in SaaS"
        report.counts["schedules_paused"] += 1
        if (paused.get("recur_frequency") != options["scan-frequency"]
                or str(paused.get("start_time")) != options["scan-start"]
                or paused.get("agent_id") != options["explorer"]
                or optional_id(paused.get("template_id")) != options.get("scan-template", "")):
            report.error(f"Schedule {target_id} is paused but its timing or assignment differs")


def migrate(source: Console, target: Console, src: list[Row], dst: list[Row],
            args: argparse.Namespace, db: sqlite3.Connection, report: Report) -> None:
    recover_pauses(target, src, dst, args, db, report)
    orgs = prepare_orgs(source, target, src, dst, args, db, report)
    copy = args.mode == "copy"
    templates: dict[str, str] = {}
    integrations: dict[str, str] = {}
    types: dict[str, str] = {}
    credentials: dict[str, str] = {}
    if args.all_orgs:
        report.scope["unrelated_target_orgs"] = sorted({o["id"] for o in dst} - {o.target_id for o in orgs})
        if args.mode != "metadata":
            credentials = compare_access(source, target, report)
            templates = definitions(source, target, True, copy, report)
            report.mappings["templates"] = templates
        if copy:
            integrations = definitions(source, target, False, True, report)
            report.mappings["custom_integrations"] = integrations
        if args.mode != "schedules":
            types = ownership_types(source, target, copy, report)
            report.mappings["ownership_types"] = types
    elif copy:
        report.review("Org scope: account definitions, ownership types and access reconciliation "
                      "require an account migration. Pre-create matching custom integrations.")

    for org in orgs:
        print(f"\n{org.name!r}: {args.mode}")
        before = report.counts.copy()
        try:
            source_tasks = tasks(org.source)
            target_tasks = tasks(org.target) if org.target else []
            if args.mode != "metadata":
                schedules(org, source_tasks, target_tasks, templates, credentials, args, db, report)
            if args.mode == "schedules":
                continue
            if copy and not args.all_orgs:
                integrations = visible_integrations(org, report)
            ready = migrate_history(org, source_tasks, target_tasks, integrations, args, db, report)
            if ready:
                migrate_metadata(org, types, report)
            else:
                report.review(f"{org.name!r}: metadata deferred until imports finish; resume the copy pass")
        except Problem as exc:
            if args.mode == "schedules":
                raise
            report.error(f"Organisation {org.name!r}: {exc}")
        finally:
            report.organisations[org.source.org_id] = {
                "name": org.name, "target": org.target_id, "counts": report.counts - before,
            }
    if copy:
        report.review("Check inventory totals, retention, Explorer enrolment, credentials, custom "
                      "scripts, SSO, access, saved searches, goals, dashboards and schedules in SaaS.")


def parse_args(argv: Optional[list[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    writes = parser.add_mutually_exclusive_group()
    writes.add_argument("--apply", action="store_true", help="Allow writes after confirming the destination ID")
    writes.add_argument("--dry-run", action="store_true", help="Read-only preview (default)")
    parser.add_argument("--confirm-target", metavar="UUID", help="Supply the exact previewed destination ID instead of typing it")
    parser.add_argument("--all-orgs", action="store_true", help="Use account keys for the full hierarchy and account definitions")
    phases = parser.add_mutually_exclusive_group()
    phases.add_argument("--metadata-only", dest="mode", action="store_const", const="metadata",
                        help="Reconcile annotations only after verifying completed imports")
    phases.add_argument("--stage-schedules", dest="mode", action="store_const", const="schedules",
                        help="Only stage eligible future recurring scans, then pause and verify")
    parser.set_defaults(mode="copy")
    parser.add_argument("--update-existing", action="store_true",
                        help="Also patch existing organisation settings and site definitions")
    parser.add_argument("--max-imports", type=int, default=0, metavar="N",
                        help="At most N new archives per organisation this run, oldest first (0: all)")
    parser.add_argument("--exclude-task", action="append", default=[], metavar="SOURCE_TASK_UUID",
                        help="Explicitly omit an unavailable, unsubmitted archive (repeatable; saved on apply)")
    parser.add_argument("--wait-seconds", type=int, default=1800,
                        help="Maximum polling time per import before stopping this site (default 1800)")
    parser.add_argument("--check-downloads", action="store_true",
                        help="Preview only: download and validate selected archives in temporary files")
    parser.add_argument("--retry-unconfirmed", default="", metavar="SOURCE_TASK_UUID",
                        help="Only after manually confirming an interrupted submission created no SaaS task")
    parser.add_argument("--state-dir", type=Path, help="Private state directory, reused across all passes")
    parser.add_argument("--save-report", action="store_true", help="Also save a private JSON report during preview")
    args = parser.parse_args(argv)
    if args.max_imports < 0 or args.wait_seconds < 1:
        parser.error("--max-imports must be nonnegative and --wait-seconds positive")
    if args.mode != "copy" and (args.max_imports or args.check_downloads or args.update_existing):
        parser.error("Import, download and update options only apply to the copy pass")
    if args.exclude_task and args.mode != "copy":
        parser.error("--exclude-task is only available in the copy pass")
    args.exclude_task = {uid(value, "excluded task ID") for value in args.exclude_task}
    if args.check_downloads and args.apply:
        parser.error("--check-downloads is only available in preview")
    if args.confirm_target and not args.apply:
        parser.error("--confirm-target requires --apply")
    if args.retry_unconfirmed:
        if not args.apply or args.mode == "metadata":
            parser.error("--retry-unconfirmed requires a copy or schedule --apply")
        args.retry_unconfirmed = uid(args.retry_unconfirmed, "source task ID")
    return args


def consoles(args: argparse.Namespace) -> tuple[Console, Console]:
    account = bool(os.getenv("RZ_SOURCE_ACCOUNT_TOKEN") or os.getenv("RZ_TARGET_ACCOUNT_TOKEN"))
    if account and (os.getenv("RZ_SOURCE_ORG_TOKEN") or os.getenv("RZ_TARGET_ORG_TOKEN")):
        raise Problem("Set only one pair of tokens: organisation OR account")
    source = Console.connect(False, account)
    target = Console.connect(True, account)
    if source.token == target.token:
        raise Problem("Source and target API keys must differ")
    sid = os.getenv("RZ_SOURCE_ORG_ID", "").strip()
    tid = os.getenv("RZ_TARGET_ORG_ID", "").strip()
    if args.all_orgs:
        if not account or sid or tid:
            raise Problem("--all-orgs requires account keys and no organisation ID overrides")
    elif account or sid or tid:
        if not sid or not tid:
            raise Problem("Set both RZ_SOURCE_ORG_ID and RZ_TARGET_ORG_ID, or use --all-orgs for an account")
        source = replace(source, org_id=uid(sid, "source organisation ID"))
        target = replace(target, org_id=uid(tid, "target organisation ID"))
    return source, target


def run(args: argparse.Namespace, source: Console, target: Console) -> int:
    src, src_id = discover(source, args.all_orgs)
    dst, dst_id = discover(target, args.all_orgs)
    scope = "account" if args.all_orgs else "organisation"
    identity = json.dumps([scope, source.base, src_id, target.base, dst_id])
    digest = hashlib.sha256(identity.encode()).hexdigest()[:16]
    directory = (args.state_dir or Path.home() / ".runzero" / f"migration-{digest}").expanduser().absolute()
    report = Report(args.mode, not args.apply, {
        "kind": scope, "source": source.base, "source_id": src_id,
        "target": target.base, "target_id": dst_id,
    })
    print(f"runZero {'APPLY' if args.apply else 'PREVIEW (no console writes)'}: {args.mode}")
    print(f"Source {scope}: {source.base}  {src_id} ({len(src)} orgs)")
    print(f"Target {scope}: {target.base}  {dst_id} ({len(dst)} orgs)")
    print(f"State directory: {directory}")
    if not args.all_orgs:
        print(f"Organisation: {src[0]['name']!r} -> {dst[0]['name']!r}")
    if args.mode == "schedules":
        print("CAUTION: SaaS creates schedules active. Eligible starts must be at least an hour "
              "ahead. The script immediately requests and verifies a pause. Check Tasks if interrupted.")
    if args.update_existing:
        print("CAUTION: existing retention settings and site definitions may change.")
    if args.apply:
        confirmation = args.confirm_target or input(f"Type the target {scope} ID to apply: ").strip()
        if confirmation != dst_id:
            raise Problem("Destination not confirmed; no changes made")
        target = replace(target, writable=True)
    if args.apply or args.save_report:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with journal(directory, identity, args.apply) as db:
        try:
            migrate(source, target, src, dst, args, db, report)
        except Problem as exc:
            report.error(str(exc))
        except (OSError, sqlite3.Error, http.client.HTTPException, KeyError, TypeError, ValueError) as exc:
            report.error(f"Stopped during {args.mode} ({type(exc).__name__}); inspect the last operation")
            raise
        except KeyboardInterrupt:
            report.error("Interrupted. Check pending imports and scheduled tasks before resuming")
            raise
        finally:
            if args.apply or args.save_report:
                suffix = "" if args.apply else "-preview"
                report.save(directory / f"{args.mode}{suffix}.json")
    print("\n" + ("Run" if args.apply else "Preview") + " summary:")
    for key, count in sorted(report.counts.items()):
        print(f"  {key.replace('_', ' ')}: {count}")
    print(f"  review items: {len(report.manual)}; errors: {len(report.errors)}")
    if not args.apply:
        print("No console changes. Preview matches use current SaaS inventory, before imports.")
    if report.counts["deferred_archives"]:
        print("History is incomplete. Resume with the same state directory.")
    return 1 if report.errors else 0


def main(argv: Optional[list[str]] = None) -> int:
    try:
        args = parse_args(argv)
        source, target = consoles(args)
    except (Problem, OSError, ValueError) as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2
    try:
        return run(args, source, target)
    except KeyboardInterrupt:
        print("\nInterrupted. Check SaaS Tasks for pending imports or active schedules before resuming.",
              file=sys.stderr)
        return 130
    except EOFError:
        print("Confirmation cancelled; no changes made", file=sys.stderr)
        return 2
    except (Problem, OSError, sqlite3.Error, http.client.HTTPException) as exc:
        print(f"Migration stopped: {exc}", file=sys.stderr)
        return 1
    except (KeyError, TypeError, ValueError) as exc:
        print(f"Migration stopped: unexpected API data ({type(exc).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
