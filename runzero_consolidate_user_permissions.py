#!/usr/bin/env python3
"""
================================================================================
  runZero Console Consolidation  —  scope migrated users to their old console's org
================================================================================

WHAT IT DOES
------------
Several old consoles (e.g. "Bell labs", "Central", "Tech") have been merged into
ONE new console. Their users were migrated, but still carry console-wide access
(superuser, all:admin, ...). On the new console each old console is now a
top-level organisation of the same name. This script makes every migrated
user's access on the NEW console:

    exactly ONE organisation   =  the org named after their old console
    at the SAME level          =  their highest role on the old console
    SUPERUSER                  ->  admin on that one org only
    superuser flag             =  off      default role (all orgs)  =  none

  * A user who existed in two old consoles gets both orgs (one PATCH).
  * Users on the new console that are not in any old console are left alone.
  * Only users whose current access differs from the desired state are changed.
  * Billing and custom roles are NOT carried over (billing is account-wide on
    the new console; custom roles may not exist there) - they are flagged.
  * Group-granted access is NOT changed. Users in groups are flagged, and after
    applying, any access still exceeding the desired state is reported.
  * A role on a parent organisation cascades to the orgs nested under it, so
    users reach anything you nest below their console's top-level org.

SAFETY
------
  * DRY_RUN = True (default) only reads and writes the report. Nothing changes.
  * Source (old) consoles are only ever read.
  * PROTECTED_EMAILS are never modified - put the owner of the TARGET key here.
  * The script refuses to apply a plan that would leave the target with no
    superuser, and lists every superuser it is about to demote.
  * Re-running is safe: users already in the desired state are reported as ok.

WHAT YOU DO
-----------
  1. On the NEW console create one top-level organisation per old console,
     named exactly like the entries in SOURCES (or set "target_org").
  2. Fill in SOURCES (Account API key of each OLD console) and TARGET (Account
     API key of the NEW console, or export RZ_TARGET_TOKEN).
  3. Run with DRY_RUN = True first (default - nothing is written):
         python3 runzero_consolidate_user_permissions.py
     Read the report. To trial a single user, put their email in ONLY_EMAILS.
  4. Set DRY_RUN = False and run again to make the changes.

API NOTES (runZero Account API)
-------------------------------
  GET  /account/users           org_roles / effective_access come back as
                                [{organization_id, role_name}] (older consoles: {org_id: role})
  PATCH /account/users/{id}     org_roles must be {org_id: role}; it UPSERTS - orgs not
                                listed are left alone, "none" deletes that org's row.
"""

import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

# ============================================================
# CONFIGURATION — edit the values below before running
# ============================================================
SOURCES = [
    # "name"        old console name; ALSO the top-level organisation on the new console
    #               its users are scoped to (add "target_org": "..." if named differently)
    # "url"         old console URL (EU: https://console-eu.runzero.com)
    # "token"       Account API key (CT-...) of the OLD console - only ever read
    {"name": "", "url": "https://console.runzero.com", "token": ""},
    {"name": "",   "url": "https://console.runzero.com", "token": ""},
    {"name": "",      "url": "https://console.runzero.com", "token": ""},
]
TARGET = {
    "url": "https://console.runzero.com",
    "token": "",             # Account API key (CT-...) of the NEW console, or export RZ_TARGET_TOKEN
}
PROTECTED_EMAILS = [         # never modified - include whoever owns the TARGET key
    # "you@example.com",
]
DRY_RUN = True               # True = preview + report only; False (or --apply) = make the changes
SKIP_CONFIRMATION = False    # True = no "type yes" prompt when applying
REPORT_DIR = ""              # "" = ./runzero_user_permissions_<UTC timestamp>
# ============================================================

# Built-in roles that grant organisation access, most privileged first (platform models/roles.go).
ORG_ROLES = ["admin", "user", "annotator", "viewer"]
NO_ACCESS = {"", "none"}
NIL_UUID = "00000000-0000-0000-0000-000000000000"
TIMEOUT = 120
RETRIES = 5

COLUMNS = ["email", "status", "old_consoles", "target_user_id", "current_superuser", "current_default_role",
           "current_org_roles", "desired_org_roles", "groups", "notes"]


# ── HTTP ──────────────────────────────────────────────────────────────────────

class APIError(Exception):
    def __init__(self, method, url, status, text):
        super().__init__("%s %s -> HTTP %s: %s" % (method, url, status, text))
        self.status = status


def api(method, base, path, token, body=None):
    url = base + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": "Bearer " + token, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    for attempt in range(1, RETRIES + 1):
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                raw = resp.read()
            return json.loads(raw.decode("utf-8")) if raw.strip() else None
        except urllib.error.HTTPError as e:
            text = e.read().decode("utf-8", "replace")[:300]
            if e.code in (429, 500, 502, 503, 504) and attempt < RETRIES:
                time.sleep(min(2 ** attempt, 30))
                continue
            if e.code in (401, 403):
                text += "  (is this an Account API key, CT-..., from THIS console?)"
            raise APIError(method, url, e.code, text)
        except (urllib.error.URLError, OSError) as e:
            if attempt < RETRIES:
                time.sleep(min(2 ** attempt, 30))
                continue
            raise APIError(method, url, "n/a", str(e))


def api_list(base, path, token):
    data = api("GET", base, path, token)
    if not isinstance(data, list):
        raise APIError("GET", base + path, "200", "expected a JSON array")
    return [d for d in data if isinstance(d, dict)]


# ── helpers ───────────────────────────────────────────────────────────────────

def norm(s):
    return str(s or "").strip().lower()


def rank(role):
    return ORG_ROLES.index(role) if role in ORG_ROLES else len(ORG_ROLES)


def highest(roles):
    best = None
    for r in roles:
        if r in ORG_ROLES and (best is None or rank(r) < rank(best)):
            best = r
    return best


def role_map(value):
    """org_roles / effective_access -> {org_id: role}, dropping no-access entries."""
    if isinstance(value, dict):
        items = value.items()
    elif isinstance(value, list):
        items = ((i.get("organization_id"), i.get("role_name")) for i in value if isinstance(i, dict))
    else:
        items = ()
    return {str(oid): norm(role) for oid, role in items if oid and norm(role) not in NO_ACCESS}


def roles_text(roles, org_names):
    return "|".join("%s=%s" % (org_names.get(o, o), r)
                    for o, r in sorted(roles.items(), key=lambda kv: norm(org_names.get(kv[0], kv[0]))))


def source_access(user):
    """(highest built-in org role or None, flags) for a user on an OLD console."""
    if user.get("client_admin"):
        return "admin", ["superuser"]
    seen = [norm(user.get("org_default_role"))]
    seen += role_map(user.get("org_roles")).values()
    seen += role_map(user.get("effective_access")).values()
    best = highest(seen)
    flags = []
    for r in sorted({r for r in seen if r not in ORG_ROLES and r not in NO_ACCESS}):
        flags.append("billing role not carried over (account-wide on the new console)" if r == "billing"
                     else "custom role %r not carried over" % r)
    if best is None and not flags:
        flags.append("no organisation access")
    return best, flags


def describe_source(user, org_names):
    if user.get("client_admin"):
        return "superuser"
    text = "all:" + (norm(user.get("org_default_role")) or "none")
    eff = role_map(user.get("effective_access"))
    return text + (" " + roles_text(eff, org_names) if eff else "")


def find_target_org(orgs, name):
    cands = [o for o in orgs if norm(o.get("name")) == norm(name) and not o.get("inactive")]
    top = [o for o in cands if str(o.get("parent_id") or NIL_UUID) == NIL_UUID and not o.get("project")]
    pick = top or cands
    if len(pick) == 1:
        return pick[0]
    if not pick:
        have = sorted(o.get("name", "") for o in orgs
                      if not o.get("inactive") and str(o.get("parent_id") or NIL_UUID) == NIL_UUID)
        sys.exit("Target console has no organisation named %r. Create it first (top level).\n"
                 "Top-level organisations found: %s" % (name, ", ".join(have) or "(none)"))
    sys.exit("Target console has %d organisations named %r - rename or set \"target_org\" to disambiguate."
             % (len(pick), name))


def expected_effective(want, orgs):
    """Roles a user is expected to hold on every target org once `want` is applied:
    a role on an org cascades down to the orgs nested under it."""
    parent = {str(o["id"]): str(o.get("parent_id") or NIL_UUID) for o in orgs if o.get("id")}
    out = {}
    for oid in parent:
        cur, hops = oid, 0
        while cur in parent and hops < 32:
            if cur in want:
                out[oid] = want[cur]
                break
            cur, hops = parent[cur], hops + 1
    return out


def parse_args():
    p = argparse.ArgumentParser(description="Scope migrated runZero users to the org named after their old console.")
    p.add_argument("--apply", action="store_true", help="make the changes (default is a dry run)")
    p.add_argument("--yes", action="store_true", help="skip the confirmation prompt when applying")
    p.add_argument("--only", default="", help="comma-separated emails: only these users may be changed")
    p.add_argument("--report-dir", default="", help="where to write the report (default: timestamped folder)")
    return p.parse_args()


# ── main ──────────────────────────────────────────────────────────────────────

def main():
    args = parse_args()
    apply = args.apply or not DRY_RUN
    only = {norm(e) for e in args.only.split(",") if norm(e)}
    protected = {norm(e) for e in PROTECTED_EMAILS}

    sources = [dict(s) for s in SOURCES if norm(s.get("token"))]
    if not sources:
        sys.exit("No source API keys filled in. Edit the SOURCES block at the top of this script first.")
    names = [str(s.get("name") or "").strip() for s in sources]
    if "" in names or len(set(map(norm, names))) != len(names):
        sys.exit("Every entry in SOURCES needs a unique, non-empty name.")
    target_token = os.environ.get("RZ_TARGET_TOKEN", "").strip() or str(TARGET.get("token") or "").strip()
    if not target_token:
        sys.exit("No TARGET token. Fill in TARGET[\"token\"] or export RZ_TARGET_TOKEN.")
    tbase = str(TARGET.get("url") or "https://console.runzero.com").rstrip("/") + "/api/v1.0"

    # ── target console ──
    print("Target  %-40s reading users and organisations ..." % tbase)
    try:
        t_users = api_list(tbase, "/account/users", target_token)
        t_orgs = api_list(tbase, "/account/orgs", target_token)
    except APIError as e:
        sys.exit("Target console failed: %s" % e)
    t_org_name = {str(o["id"]): o.get("name", "") for o in t_orgs if o.get("id")}
    t_by_email = {norm(u.get("email")): u for u in t_users if norm(u.get("email"))}
    for s in sources:
        s["org"] = find_target_org(t_orgs, s.get("target_org") or s["name"])
        print("        %-20s -> target organisation %r (%s)" % (s["name"], s["org"].get("name"), s["org"]["id"]))
    print("        %d users, %d organisations" % (len(t_users), len(t_orgs)))

    # ── source consoles ──
    desired = {}    # email -> {target org id: role}
    found_in = {}   # email -> ["Bell labs: superuser", ...]
    flags = {}      # email -> ["Bell labs: custom role ...", ...]
    for s in sources:
        base = str(s.get("url") or "https://console.runzero.com").rstrip("/") + "/api/v1.0"
        print("Source  %-20s reading users ..." % s["name"], end=" ")
        try:
            users = api_list(base, "/account/users", s["token"])
            orgs = api_list(base, "/account/orgs", s["token"])
        except APIError as e:
            sys.exit("\nSource console %r failed: %s" % (s["name"], e))
        s_org_name = {str(o["id"]): o.get("name", "") for o in orgs if o.get("id")}
        oid = str(s["org"]["id"])
        for u in users:
            email = norm(u.get("email"))
            if not email:
                continue
            best, fl = source_access(u)
            found_in.setdefault(email, []).append("%s: %s" % (s["name"], describe_source(u, s_org_name)))
            flags.setdefault(email, []).extend("%s: %s" % (s["name"], f) for f in fl)
            if best:
                want = desired.setdefault(email, {})
                if oid not in want or rank(best) < rank(want[oid]):
                    want[oid] = best
        print("%d users" % len(users))

    # ── plan ──
    rows, changes = [], []
    for email in sorted(found_in):
        tu = t_by_email.get(email)
        want = desired.get(email, {})
        notes = list(flags.get(email, []))
        groups = sorted(g.get("name", "") for g in (tu or {}).get("groups") or [] if isinstance(g, dict))
        if groups:
            notes.append("in groups: %s (group-granted access is not changed by this script)" % ", ".join(groups))
        cur_roles = role_map(tu.get("org_roles")) if tu else {}
        if email in protected:
            status = "protected"
        elif tu is None:
            status = "missing_on_target"
        elif not want:
            status = "skipped"
            notes.append("no built-in organisation role on any old console - review by hand")
        elif not tu.get("client_admin") and norm(tu.get("org_default_role")) in NO_ACCESS and cur_roles == want:
            status = "ok"
        elif only and email not in only:
            status = "change_filtered"
        else:
            status = "change"
            body = {"client_admin": False, "org_default_role": "none",
                    "org_roles": dict({o: "none" for o in cur_roles if o not in want}, **want)}
            changes.append({"email": email, "user": tu, "want": want, "body": body})
        rows.append({
            "email": email, "status": status, "old_consoles": " ; ".join(found_in[email]),
            "target_user_id": (tu or {}).get("id", ""),
            "current_superuser": ("yes" if tu.get("client_admin") else "no") if tu else "",
            "current_default_role": (norm(tu.get("org_default_role")) or "none") if tu else "",
            "current_org_roles": roles_text(cur_roles, t_org_name),
            "desired_org_roles": roles_text(want, t_org_name),
            "groups": "|".join(groups), "notes": " ; ".join(notes),
        })
    for email, tu in sorted(t_by_email.items()):
        if email in found_in:
            continue
        rows.append({
            "email": email, "status": "untouched", "old_consoles": "",
            "target_user_id": tu.get("id", ""), "current_superuser": "yes" if tu.get("client_admin") else "no",
            "current_default_role": norm(tu.get("org_default_role")) or "none",
            "current_org_roles": roles_text(role_map(tu.get("org_roles")), t_org_name), "desired_org_roles": "",
            "groups": "|".join(sorted(g.get("name", "") for g in tu.get("groups") or [] if isinstance(g, dict))),
            "notes": "not found in any old console - left as is",
        })
    by_email = {r["email"]: r for r in rows}

    # ── superuser safety ──
    superusers = {e for e, u in t_by_email.items() if u.get("client_admin")}
    demoting = {c["email"] for c in changes if c["user"].get("client_admin")}
    remaining = superusers - demoting

    print("\n%-40s %-17s %s" % ("EMAIL", "STATUS", "DESIRED ACCESS ON TARGET"))
    for r in rows:
        if r["status"] == "untouched":
            continue
        print("%-40s %-17s %s" % (r["email"][:40], r["status"], r["desired_org_roles"] or "-"))
    counts = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    print("\nSummary: " + ", ".join("%s=%d" % kv for kv in sorted(counts.items())))
    if demoting:
        print("\nSUPERUSERS that will lose the superuser flag: " + ", ".join(sorted(demoting)))
    print("Superusers remaining on the target afterwards: %s" % (", ".join(sorted(remaining)) or "NONE"))
    if protected:
        print("Protected (never modified): " + ", ".join(sorted(protected)))

    # ── report ──
    out = args.report_dir or REPORT_DIR or "runzero_user_permissions_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "plan.json"), "w", encoding="utf-8") as fh:
        json.dump([{"email": c["email"], "user_id": c["user"].get("id"), "body": c["body"]} for c in changes], fh, indent=2)

    def write_report():
        with open(os.path.join(out, "user_permissions.csv"), "w", newline="", encoding="utf-8-sig") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS)
            w.writeheader()
            w.writerows(rows)

    write_report()
    print("Report: %s" % os.path.abspath(out))

    if not changes:
        print("\nNothing to change.")
        return
    if not apply:
        print("\nDRY RUN - nothing was changed. Re-run with --apply to make the %d change(s)." % len(changes))
        return
    if not remaining:
        sys.exit("\nREFUSING to apply: the target would be left with no superuser. "
                 "Add at least one account to PROTECTED_EMAILS.")
    if not (args.yes or SKIP_CONFIRMATION):
        print("\nAbout to PATCH %d user(s) on %s." % (len(changes), tbase))
        if input("  Type 'yes' to continue: ").strip().lower() != "yes":
            sys.exit("Aborted.")

    # ── apply ──
    failed = 0
    for c in changes:
        r = by_email[c["email"]]
        try:
            api("PATCH", tbase, "/account/users/" + str(c["user"]["id"]), target_token, c["body"])
            r["status"] = "changed"
            print("changed  %s" % c["email"])
        except APIError as e:
            failed += 1
            r["status"] = "failed"
            r["notes"] = (r["notes"] + " ; " if r["notes"] else "") + "PATCH failed: %s" % e
            print("FAILED   %s: %s" % (c["email"], e))

    # ── verify ──
    try:
        after = {norm(u.get("email")): u for u in api_list(tbase, "/account/users", target_token)}
    except APIError as e:
        print("\nCould not re-read the target to verify: %s" % e)
        after = {}
    for c in changes:
        r, u = by_email[c["email"]], after.get(c["email"])
        if r["status"] != "changed" or u is None:
            continue
        problems = []
        if u.get("client_admin"):
            problems.append("still superuser")
        if norm(u.get("org_default_role")) not in NO_ACCESS:
            problems.append("default role is %r" % norm(u.get("org_default_role")))
        if role_map(u.get("org_roles")) != c["want"]:
            problems.append("explicit roles are %s" % (roles_text(role_map(u.get("org_roles")), t_org_name) or "(none)"))
        expected = expected_effective(c["want"], t_orgs)
        extra = {o: role for o, role in role_map(u.get("effective_access")).items()
                 if o not in expected or rank(role) < rank(expected[o])}
        if extra:
            problems.append("effective access still includes %s (granted via groups?)" % roles_text(extra, t_org_name))
        if problems:
            r["status"] = "changed_verify"
            r["notes"] = (r["notes"] + " ; " if r["notes"] else "") + "after apply: " + "; ".join(problems)
            print("VERIFY   %s: %s" % (c["email"], "; ".join(problems)))
    write_report()

    done = sum(1 for c in changes if by_email[c["email"]]["status"] in ("changed", "changed_verify"))
    print("\n%d changed, %d failed. Report updated: %s" % (done, failed, os.path.abspath(out)))
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
