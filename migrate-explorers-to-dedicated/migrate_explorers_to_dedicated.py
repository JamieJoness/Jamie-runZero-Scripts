#!/usr/bin/env python3
"""Reconnect selected US SaaS Explorers after a runZero database migration.

Set RZ_TARGET_URL, RZ_SOURCE_ACCOUNT_TOKEN and RZ_TARGET_ACCOUNT_TOKEN.
For a consolidated tenant, specify the top-level destination organisation with
--target-parent. Only rows marked online are selected from a status export.
Preview by default. Only --apply with interactive confirmation can queue an
Explorer reinstall. Existing tasks and destination records are never edited.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import hmac
import http.client
import json
import os
import re
import sqlite3
import ssl
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, Iterator, Optional
from urllib.parse import urlencode


US = "console.runzero.com"
NIL = str(uuid.UUID(int=0))
Row = Dict[str, Any]
TASK_FIELDS = (
    "name", "description", "status", "site_id", "template_id", "source_id",
    "recur_frequency", "start_time", "grace_period", "explorer_group_id",
    "hosted_zone_id", "custom_integration_id",
)


class Problem(RuntimeError):
    def __init__(self, message: str, status: int = 0):
        super().__init__(message)
        self.status = status


def identifier(value: Any, label: str, allow_nil: bool = False) -> str:
    try:
        result = str(uuid.UUID(str(value)))
    except ValueError:
        raise Problem(f"Invalid {label}: expected a UUID") from None
    if not allow_nil and result == NIL:
        raise Problem(f"Empty {label}")
    return result


def dedicated_host(url: str) -> str:
    match = re.fullmatch(
        r"https://([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.runzero\.com)(?:/api/v1\.0)?/?",
        url.strip().lower(),
    )
    if not match or match[1] in (US, "console-eu.runzero.com"):
        raise Problem("RZ_TARGET_URL must be your dedicated https://<tenant>.runzero.com URL")
    return match[1]


@dataclass(frozen=True)
class Explorer:
    organization_id: str
    explorer_id: str
    organization: str = ""
    explorer_name: str = ""
    site_id: str = ""

    @property
    def path(self) -> str:
        return f"/org/explorers/{self.explorer_id}"


def selections(path: Path, only: Optional[str], *, require_status: bool = False) -> list[Explorer]:
    selected = {}
    labels = set()
    offline = set()
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        delimiter = "\t" if "\t" in source.readline() else ","
        source.seek(0)
        reader = csv.DictReader(source, delimiter=delimiter, strict=True)
        headers = [h.strip().lower() for h in reader.fieldnames or []]
        if not {"organization_id", "explorer_id"}.issubset(headers) or len(set(headers)) != len(headers):
            raise Problem("Use unique column headers including organization_id and explorer_id")
        if require_status and "status" not in headers:
            raise Problem("A consolidated migration requires a CSV with a status column")
        reader.fieldnames = headers
        for row in reader:
            line = f"CSV line {reader.line_num}"
            if None in row or None in row.values():
                raise Problem(f"{line}: wrong number of columns")
            fields = {k: v.strip() for k, v in row.items()}
            eid = identifier(fields["explorer_id"], f"{line} explorer_id")
            oid = identifier(fields["organization_id"], f"{line} organization_id")
            if eid in selected or eid in offline:
                raise Problem(f"{line}: duplicate Explorer ID {eid}; select one row per Explorer")
            if fields.get("console"):
                labels.add(fields["console"].casefold())
            if "status" in fields:
                status = fields["status"].casefold()
                if status == "offline":
                    offline.add(eid)
                    continue
                if status != "online":
                    raise Problem(f"{line}: expected online or offline in the status column")
            site = fields.get("site_id", "")
            if site:
                site = identifier(site, f"{line} site_id", allow_nil=True)
            selected[eid] = Explorer(oid, eid, fields.get("organization", ""),
                                     fields.get("explorer_name", ""), site)
    if len(labels) > 1:
        raise Problem("Mixed console labels. Supply only the approved US source rows")
    if not selected and not offline:
        raise Problem("The CSV contains no Explorers")
    if "status" in headers:
        print(f"CSV: {len(selected)} online across {len({e.organization_id for e in selected.values()})} "
              f"organisations; {len(offline)} offline skipped.")
    if only:
        eid = identifier(only, "--only")
        if eid in offline:
            raise Problem("--only cannot select an Explorer marked offline in the CSV")
        if eid not in selected:
            raise Problem("--only must identify an Explorer in the CSV")
        return [selected[eid]]
    return list(selected.values())


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class Branch:
    name: str
    id: str
    children: dict[str, list[str]]


@dataclass(frozen=True)
class Console:
    host: str
    key: str = field(repr=False)
    opener: urllib.request.OpenerDirector = field(repr=False)
    branch: Optional[Branch] = None

    @classmethod
    def connect(cls, host: str, variable: str) -> Console:
        key = os.getenv(variable, "").strip()
        if not re.fullmatch(r"CT[\x21-\x7e]+", key):
            raise Problem(f"Set {variable} to an account API key")
        opener = urllib.request.build_opener(
            NoRedirect, urllib.request.HTTPSHandler(context=ssl.create_default_context())
        )
        return cls(host, key, opener)

    def request(self, explorer: Optional[Explorer], path: str, *, search: str = "", move_to: str = "") -> Any:
        if explorer is None and (self.host == US or path != "/account/orgs"):
            raise Problem("Only the dedicated organisation list may be read without an organisation ID")
        params = {"_oid": explorer.organization_id} if explorer else {}
        if search:
            params["search"] = search
        url = f"https://{self.host}/api/v1.0{path}"
        if params:
            url += "?" + urlencode(params)
        headers = {"Authorization": "Bearer " + self.key, "Accept": "application/json",
                   "User-Agent": "runzero-explorer-catchup/1.0"}
        data = None
        if move_to:
            if (not explorer or self.host != US or path != explorer.path + "/reassign" or search
                    or dedicated_host("https://" + move_to) != move_to):
                raise Problem("Refusing a write outside the US Explorer reassignment route")
            headers["Content-Type"] = "application/json"
            data = json.dumps({"new_host": move_to}).encode()
        req = urllib.request.Request(url, data=data, headers=headers)
        label = f"{self.host} {req.get_method()} {path}"
        for attempt in range(4):
            delay = 2 ** attempt
            try:
                with self.opener.open(req, timeout=30) as response:
                    expected = 204 if move_to else 200
                    if response.status != expected:
                        raise Problem(f"{label}: expected HTTP {expected}, received {response.status}")
                    if move_to:
                        return None
                    return json.load(response)
            except urllib.error.HTTPError as exc:
                exc.close()
                retry_after = exc.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    delay = max(1, int(retry_after))
                if (move_to or attempt == 3 or delay > 60
                        or exc.code not in (429, 500, 502, 503, 504)):
                    raise Problem(f"{label}: HTTP {exc.code}", exc.code) from None
            except (OSError, http.client.HTTPException) as exc:
                reason = getattr(exc, "reason", exc)
                fatal_tls = isinstance(reason, ssl.SSLError) and not isinstance(reason, ssl.SSLEOFError)
                if move_to or attempt == 3 or fatal_tls:
                    raise Problem(f"{label}: {type(reason).__name__}; check HTTPS connectivity") from None
            except ValueError:
                raise Problem(f"{label}: invalid JSON") from None
            print(f"  {label}: retrying read in {delay}s", file=sys.stderr)
            time.sleep(delay)
        raise Problem(f"{label}: failed after retries")

    def get(self, explorer: Explorer, path: str) -> Row:
        value = self.request(explorer, path)
        if not isinstance(value, dict) or not value.get("id"):
            raise Problem(f"{self.host} {path}: expected a single record")
        return value

    def listing(self, explorer: Optional[Explorer], path: str, search: str = "") -> list[Row]:
        value = self.request(explorer, path, search=search)
        if not isinstance(value, list) or not all(isinstance(v, dict) for v in value):
            raise Problem(f"{self.host} {path}: expected a list")
        return value


def target_branch(target: Console, name: str) -> Branch:
    orgs = target.listing(None, "/account/orgs")
    parents = [org for org in orgs if org.get("name") == name
               and org.get("parent_id") in (NIL, None, "")]
    if len(parents) != 1 or parents[0].get("inactive") or parents[0].get("demo"):
        raise Problem(f"Expected exactly one active, non-demo top-level organisation named {name!r}")
    parent_id = identifier(parents[0].get("id"), "target parent ID")
    children: dict[str, list[str]] = {}
    for org in orgs:
        if org.get("parent_id") == parent_id:
            child = org.get("name")
            if not isinstance(child, str) or not child:
                raise Problem(f"Unnamed child under {name!r}")
            children.setdefault(child, []).append(identifier(org.get("id"), "target child ID"))
    return Branch(name, parent_id, children)


def check_organization(source: Console, target: Console, item: Explorer) -> str:
    old = source.get(item, "/org")
    if old["id"] != item.organization_id or old.get("inactive") or old.get("demo"):
        raise Problem("Inactive, demo or mismatched source organisation")
    name = old.get("name")
    if not isinstance(name, str) or not name.strip() or (item.organization and item.organization != name):
        raise Problem("Organisation name differs between the CSV and US console")
    expected_parent = old.get("parent_id") or NIL
    if target.branch:
        if expected_parent != NIL:
            raise Problem("Expected a top-level source organisation for a consolidated move")
        matches = target.branch.children.get(name, [])
        if len(matches) != 1:
            raise Problem(f"Expected one direct child named {name!r} under {target.branch.name!r}; found {len(matches)}")
        if matches[0] != item.organization_id:
            raise Problem("Target child has a different UUID; host reassignment cannot change organisations")
        expected_parent = target.branch.id

    new = target.get(item, "/org")
    if (new["id"] != item.organization_id or new.get("name") != name
            or new.get("inactive") or new.get("demo")):
        raise Problem("Inactive, demo or mismatched target organisation")
    if (new.get("parent_id") or NIL) != expected_parent:
        raise Problem("Target organisation has a different parent; check --target-parent")
    # Reassignment changes the host only. The existing enrolment must work on both sides.
    old_token, new_token = old.get("download_token"), new.get("download_token")
    if (not isinstance(old_token, str) or not isinstance(new_token, str)
            or not re.fullmatch(r"DT[0-9A-Fa-f]{28}", old_token)
            or not hmac.compare_digest(old_token.encode(), new_token.encode())):
        raise Problem("Cannot confirm matching organisation enrolment on both consoles")
    return name


def check_record(record: Row, item: Explorer) -> None:
    if (record.get("id") != item.explorer_id or record.get("organization_id") != item.organization_id
            or record.get("inactive") or not isinstance(record.get("connected"), bool)):
        raise Problem("Explorer is missing, inactive or outside the requested organisation")
    if any(not isinstance(record.get(k), str) or not record[k].strip() for k in ("host_id", "name")):
        raise Problem("Missing host identity or Explorer name")
    if item.explorer_name and item.explorer_name != record["name"]:
        raise Problem("Explorer name differs from CSV")
    site = identifier(record.get("site_id"), "Explorer site ID", allow_nil=True)
    if item.site_id and item.site_id != site:
        raise Problem("Site assignment differs from CSV")


def find_explorer(api: Console, item: Explorer) -> Row:
    records = api.listing(item, "/org/explorers")
    matches = [r for r in records if r.get("id") == item.explorer_id]
    if len(matches) != 1:
        raise Problem(f"{api.host}: expected exactly one Explorer with the exported ID")
    match = matches[0]
    check_record(match, item)
    # On registration the hub looks up the organisation and host ID, not the name.
    if sum(r.get("host_id") == match["host_id"] for r in records) != 1:
        raise Problem(f"{api.host}: ambiguous host identity in this organisation")
    return match


def recurring_scans(api: Console, item: Explorer, site_id: str) -> dict[str, Row]:
    search = f"type:scan recur:true agent_id:{item.explorer_id}"
    tasks = api.listing(item, "/org/tasks", search)
    if len(tasks) >= 1000:
        raise Problem(f"{api.host}: task listing reached the API limit; cannot verify all schedules")
    result = {}
    for task in tasks:
        tid = identifier(task.get("id"), "recurring task ID")
        if (tid in result or task.get("organization_id") != item.organization_id
                or task.get("agent_id") != item.explorer_id or task.get("type") != "scan"
                or task.get("recur") is not True or task.get("hidden")
                or task.get("explorer_group_id") not in (None, "", NIL)
                or task.get("hosted_zone_id") not in (None, "", NIL)):
            raise Problem(f"{api.host}: unexpected or indirect assignment for task {tid}")
        if (task.get("status") not in ("active", "paused") or not task.get("recur_frequency")
                or not isinstance(task.get("params"), dict)
                or not isinstance(task.get("start_time"), int) or not isinstance(task.get("grace_period"), int)):
            raise Problem(f"{api.host}: incomplete or unsupported recurring scan {tid}")
        if site_id not in (NIL, identifier(task.get("site_id"), "task site ID")):
            raise Problem(f"{api.host}: task {tid} does not match the Explorer's site")
        config = {k: task.get(k) for k in TASK_FIELDS}
        # The hub updates this parameter on every run, independently on each console.
        config["params"] = {k: v for k, v in task["params"].items() if k != "task-last-started-at"}
        result[tid] = config
    return result


def compare_scans(source: Console, target: Console, item: Explorer, site_id: str) -> dict[str, Row]:
    old = recurring_scans(source, item, site_id)
    new = recurring_scans(target, item, site_id)
    if old.keys() != new.keys():
        missing = ", ".join(sorted(old.keys() - new.keys())) or "none"
        extra = ", ".join(sorted(new.keys() - old.keys())) or "none"
        raise Problem(f"Recurring scan IDs differ: missing on target: {missing}; extra: {extra}")
    if not old:
        raise Problem("No directly assigned recurring scans to verify")
    for tid, config in old.items():
        changed = [k for k, v in config.items() if new[tid][k] != v]
        if changed:
            raise Problem(f"Recurring scan {tid} differs: {', '.join(changed)}")
    return old


@dataclass
class Result:
    item: Explorer
    status: str = "BLOCKED"
    reason: str = ""
    name: str = ""
    organization: str = ""
    target_parent: str = ""
    tasks: list[str] = field(default_factory=list)
    fingerprint: str = field(default="", repr=False)

    def show(self) -> None:
        organization = self.organization or self.item.organization
        if self.target_parent:
            organization = f"{self.target_parent} > {organization}"
        print(f"{self.status:10} {organization!r} / "
              f"{self.name or self.item.explorer_name!r} ({self.item.explorer_id}) "
              f"{len(self.tasks)} matching scans. {self.reason}", flush=True)

    def report(self) -> Row:
        return {
            "explorer_id": self.item.explorer_id, "organization_id": self.item.organization_id,
            "explorer_name": self.name or self.item.explorer_name,
            "target_parent": self.target_parent,
            "organization": self.organization or self.item.organization,
            "status": self.status, "reason": self.reason, "matching_task_ids": self.tasks,
        }


def utc_time(timestamp: int) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(timestamp))


def connection_state(record: Row) -> str:
    state = "offline"
    if record["connected"]:
        state = "initialising" if record.get("initializing") else "online"
    for key, label in (("last_checkin", "last check-in"), ("last_log_upload", "last log upload")):
        stamp = record.get(key)
        if isinstance(stamp, int) and stamp > 0:
            state += f", {label} {utc_time(stamp)}"
    return state


def inspect_pair(source: Console, target: Console, item: Explorer, attempted: bool) -> Result:
    result = Result(item, target_parent=target.branch.name if target.branch else "")
    try:
        result.organization = check_organization(source, target, item)
        old = find_explorer(source, item)
        new = find_explorer(target, item)
        result.name = old["name"]
        keys = ("host_id", "site_id", "name", "os", "arch")
        changed = [key for key in keys if old.get(key) != new.get(key)]
        if changed:
            raise Problem("Explorer records differ: " + ", ".join(changed))
        configs = compare_scans(source, target, item, old["site_id"])
        result.tasks = sorted(configs)
        snapshot = [result.organization, [old.get(key) for key in keys], configs]
        result.fingerprint = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
        if new["connected"] and not old["connected"] and not new.get("initializing"):
            result.status = "VERIFIED"
            result.reason = "Online only on the dedicated console."
        elif attempted:
            result.status = "PENDING"
            result.reason = (f"US: {connection_state(old)}. Dedicated: {connection_state(new)}. "
                             "Prior request not verified; will not resubmit.")
        elif not old["connected"] or new["connected"] or old.get("initializing"):
            result.reason = (f"Expected US online and dedicated offline. US connected={old['connected']}, "
                             f"dedicated connected={new['connected']}. Check for a restart.")
        else:
            search = (f"agent_id:{item.explorer_id} recur:false "
                      "(status:=active OR status:=queued OR status:=connecting OR status:=processing OR status:=stopping)")
            if source.listing(item, "/org/tasks", search):
                raise Problem("US Explorer has in-flight work. Retry when it is idle.")
            result.status = "READY"
            result.reason = "Online on US, offline on dedicated."
    except Problem as exc:
        result.reason = str(exc)
    return result


@contextmanager
def journal(directory: Path, apply: bool) -> Iterator[sqlite3.Connection]:
    path = directory / "reassignments.sqlite3"
    if path.is_symlink():
        raise Problem("Refusing to follow a journal symlink")
    if apply:
        if not path.exists():
            os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        location = str(path)
    else:
        location = path.as_uri() + "?mode=ro" if path.exists() else ":memory:"
    with closing(sqlite3.connect(location, uri=not apply)) as db:
        if apply or location == ":memory:":
            db.execute("""CREATE TABLE IF NOT EXISTS moves (
                explorer TEXT PRIMARY KEY, org TEXT, target TEXT, submitted INTEGER)""")
        yield db


def wait_for_move(source: Console, target: Console, planned: Result, timeout: int) -> Result:
    item = planned.item
    deadline = time.monotonic() + timeout
    while True:
        new = target.get(item, item.path)
        check_record(new, item)
        remaining = deadline - time.monotonic()
        connected = new["connected"] and not new.get("initializing")
        if connected or remaining <= 0:
            old = source.get(item, item.path)
            check_record(old, item)
            if connected and not old["connected"]:
                verified = inspect_pair(source, target, item, attempted=True)
                if verified.status != "VERIFIED":
                    raise Problem(f"Post-move verification failed: {verified.reason}")
                if verified.fingerprint != planned.fingerprint:
                    raise Problem("Explorer identity or schedule settings changed during the move")
                return verified
            if remaining <= 0:
                raise Problem(f"Timed out waiting for a verified reconnection. US: {connection_state(old)}. "
                              f"Dedicated: {connection_state(new)}. Run --verify --only {item.explorer_id}.")
        time.sleep(min(10, remaining))


def move(source: Console, target: Console, planned: Result, db: sqlite3.Connection,
         timeout: int) -> Result:
    item = planned.item
    current = inspect_pair(source, target, item, attempted=False)
    if current.status != "READY":
        return current
    if current.fingerprint != planned.fingerprint:
        raise Problem("Explorer or schedule changed after confirmation. Preview again.")

    # The API queues a hidden task and returns no task ID. Reserve before POST,
    # including across processes, so a lost response cannot cause a second reinstall.
    with db:
        db.execute("INSERT INTO moves VALUES (?,?,?,?)",
                   (item.explorer_id, item.organization_id, target.host, int(time.time())))
    planned.status = "UNVERIFIED"
    planned.reason = "Submission started. Check both consoles before continuing."
    print(f"Requesting reassignment for {item.explorer_id} to {target.host}", flush=True)
    try:
        source.request(item, item.path + "/reassign", move_to=target.host)
    except Problem as exc:
        if exc.status in (400, 401, 403, 404, 405, 415, 422, 429):
            with db:
                db.execute("DELETE FROM moves WHERE explorer=?", (item.explorer_id,))
        raise
    print("  Request accepted. Waiting for the dedicated console to confirm check-in.", flush=True)
    return wait_for_move(source, target, current, timeout)


def save_report(path: Path, target: str, results: list[Result]) -> None:
    data = {"source": US, "target": target, "timestamp": int(time.time()),
            "explorers": [r.report() for r in results]}
    out = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
    tmp = Path(out.name)
    try:
        with out:
            json.dump(data, out, indent=2)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    print(f"Report: {path}")


def run(args: argparse.Namespace, selected: list[Explorer], source: Console, target: Console) -> int:
    folder = (args.state_dir or Path.home() / ".runzero" / "explorer-reassignment").expanduser().absolute()
    if args.apply or args.save_report:
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    mode = "apply" if args.apply else "verify" if args.verify else "preview"
    print(f"{mode.upper()}: {US} -> {target.host}; {len(selected)} CSV selection(s)")
    if args.target_parent:
        branch = target_branch(target, args.target_parent)
        print(f"Target parent: {branch.name!r} ({branch.id}); direct children only")
        target = replace(target, branch=branch)
    print(f"State directory: {folder}")
    results = []
    unresolved = []
    with journal(folder, args.apply) as db:
        for item in selected:
            prior = db.execute("SELECT org,target,submitted FROM moves WHERE explorer=?",
                               (item.explorer_id,)).fetchone()
            if prior and prior[:2] != (item.organization_id, target.host):
                result = Result(item, reason="Previous request used a different organisation or console")
            else:
                result = inspect_pair(source, target, item, attempted=bool(prior))
            if prior and result.status != "VERIFIED":
                result.reason = f"Request recorded {utc_time(prior[2])}. {result.reason}"
                unresolved.append(item.explorer_id)
            results.append(result)
            result.show()

        if args.apply and unresolved:
            raise Problem(f"No new requests sent. {len(unresolved)} prior request(s) unresolved. "
                          f"Check the first with --verify --only {unresolved[0]}.")
        ready = [i for i, result in enumerate(results) if result.status == "READY"]
        try:
            if args.apply and ready:
                phrase = f"MOVE {len(ready)} TO {target.host}"
                print("This can restart the READY Explorers. Existing active schedules may resume immediately.")
                if input(f"Type {phrase} to continue: ").strip() != phrase:
                    raise Problem("Not confirmed. No reassignments submitted.")
                if target.branch:
                    refreshed = target_branch(target, target.branch.name)
                    if refreshed.id != target.branch.id:
                        raise Problem("Destination parent changed after confirmation. Preview again.")
                    target = replace(target, branch=refreshed)
                for index in ready:
                    result = results[index]
                    try:
                        results[index] = move(source, target, result, db, args.wait_seconds)
                    except Problem as exc:
                        result.status = "UNVERIFIED"
                        result.reason = str(exc)
                    results[index].show()
                    if results[index].status != "VERIFIED":
                        print("Stopping before the next Explorer. Review the last request.", file=sys.stderr)
                        break
        finally:
            if args.apply or args.save_report:
                scope = f"{target.host}-{target.branch.id}" if target.branch else target.host
                save_report(folder / f"{scope}-{mode}.json", target.host, results)

    print("Summary:", dict(Counter(r.status for r in results)))
    if not args.apply:
        print("Read-only. No reassignment requests sent.")
    successful = {"VERIFIED"} if args.apply or args.verify else {"READY", "VERIFIED"}
    return int(any(r.status not in successful for r in results))


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--csv", type=Path, required=True, help="US export; only online rows if status is present")
    parser.add_argument("--target-parent", metavar="NAME", type=str.strip,
                        help="Exact top-level name on the dedicated console for this US account")
    parser.add_argument("--only", metavar="EXPLORER_UUID", help="Select one Explorer from the CSV for a pilot")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dry-run", action="store_true", help="Check readiness only (default)")
    modes.add_argument("--apply", action="store_true", help="Confirm and reassign READY Explorers one at a time")
    modes.add_argument("--verify", action="store_true", help="Read-only; require every selected Explorer to be verified")
    parser.add_argument("--wait-seconds", type=int, default=300, help="Polling timeout per move (default 300)")
    parser.add_argument("--save-report", action="store_true", help="Save JSON for read-only runs as well as apply")
    parser.add_argument("--state-dir", type=Path, help="Private journal and report directory; reuse on every run")
    args = parser.parse_args(argv)
    try:
        if args.wait_seconds < 1:
            raise Problem("--wait-seconds must be positive")
        if args.target_parent == "":
            raise Problem("--target-parent requires a non-empty organisation name")
        selected = selections(args.csv, args.only, require_status=args.target_parent is not None)
        if not selected:
            print("No online rows to check. No console requests sent.")
            return 0
        source_url = os.getenv("RZ_SOURCE_URL", f"https://{US}").strip().lower().rstrip("/")
        if source_url not in (f"https://{US}", f"https://{US}/api/v1.0"):
            raise Problem("This tool only moves Explorers from US SaaS. Check RZ_SOURCE_URL and your source key")
        host = dedicated_host(os.getenv("RZ_TARGET_URL", ""))
        source = Console.connect(US, "RZ_SOURCE_ACCOUNT_TOKEN")
        target = Console.connect(host, "RZ_TARGET_ACCOUNT_TOKEN")
        if source.key == target.key:
            raise Problem("Use distinct account API keys for the two consoles")
    except (Problem, csv.Error, UnicodeError, OSError) as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2
    try:
        return run(args, selected, source, target)
    except (Problem, OSError, sqlite3.Error) as exc:
        print(f"Stopped: {exc}", file=sys.stderr)
        return 1
    except EOFError:
        print("Confirmation cancelled. No reassignments submitted.", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\nInterrupted. Check both consoles with --verify before continuing.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
