#!/usr/bin/env python3
"""
================================================================================
  runZero Console Consolidation  —  scope migrated users to their old console's org
================================================================================

WHAT IT DOES
------------
Several old consoles (e.g. "Old console A", "Old console B") have been merged into
ONE new console. Their users were migrated, but still carry console-wide access
(superuser, all:admin, ...). On the new console each old console is now a
top-level organisation of the same name. This script makes every migrated
user's access on the NEW console:

    exactly ONE organisation   =  the org named after their old console
    at the SAME level          =  their highest role on the old console
    SUPERUSER                  ->  admin on that one org only
    superuser flag             =  off      default role (all orgs)  =  none

  * A user who existed in two old consoles gets both orgs (one PATCH).
  * A user with NO access at all on the old console gets no access at all on
    the new console (superuser off, every organisation No Access).
  * Users on the new console that are not in any old console are left alone.
  * Only users whose current access differs from the desired state are changed.
  * Custom roles are NOT carried over (they may not exist on the new console);
    the user gets their highest built-in role and the custom role is flagged.
    A user with ONLY a custom role is left alone and flagged.
  * Billing is account-wide on the new console (it cannot be set per org).
    A billing-ONLY user is left alone and flagged for manual review. A user who
    had billing AND an organisation role keeps Billing as their default role
    alongside that organisation role.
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
  1. On the NEW console create one top-level organisation per old console and
     put its exact name in that console's "target_org" below.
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
  429                           "account request rate exceeded" (per account, shared by all its
                                keys) is retried with Retry-After for up to THROTTLE_WAIT_MAX.
                                "rate limit exceeded" with X-API-Usage-Remaining: 0 is this
                                key's DAILY allowance (resets 00:00 UTC) - the run stops and
                                tells you; a new Account API key has its own allowance.
"""

import csv
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

# ============================================================
# CONFIGURATION — edit the values below before running
# ============================================================
SOURCES = [
    # One entry per OLD console. The script cannot tell what a console is called -
    # the token decides which console is read - so you name things here:
    #   "console"     a label of your choosing for the old console; only used in the
    #                 output and report to show where a user came from
    #   "target_org"  the EXACT name of the top-level organisation on the NEW console
    #                 that this console's users will be given access to
    #   "url"         old console URL (EU: https://console-eu.runzero.com)
    #   "token"       Account API key (CT-...) of the OLD console - only ever read
    {"console": "old console A", "target_org": "Org A", "url": "https://console.runzero.com", "token": ""},
    {"console": "old console B", "target_org": "Org B", "url": "https://console.runzero.com", "token": ""},
    {"console": "old console C", "target_org": "Org C", "url": "https://console.runzero.com", "token": ""},
]
TARGET = {
    "url": "https://console.runzero.com",
    "token": "",             # Account API key (CT-...) of the NEW console, or export RZ_TARGET_TOKEN
}
PROTECTED_EMAILS = [         # never modified - include whoever owns the TARGET key
    # "you@example.com",
]
ONLY_EMAILS = [              # non-empty = only these users may be changed (everyone else is reported
    # "someone@example.com",  #   as change_filtered) - handy for trialling a single user first
]
DRY_RUN = True               # True = preview + report only; False = make the changes
SKIP_CONFIRMATION = False    # True = no "type yes" prompt when DRY_RUN is False
REPORT_DIR = ""              # "" = ./runzero_user_permissions_<UTC timestamp>
# ============================================================

# Built-in roles that grant organisation access, most privileged first (platform models/roles.go).
ORG_ROLES = ["admin", "user", "annotator", "viewer"]
NO_ACCESS = {"", "none"}
NIL_UUID = "00000000-0000-0000-0000-000000000000"
TIMEOUT = 120
RETRIES = 5                  # attempts for 5xx / network errors
THROTTLE_WAIT_MAX = 900      # seconds to keep retrying ONE request that is refused with 429 "request rate exceeded"
WRITE_PAUSE = 0.25           # seconds between PATCHes - the cloud allows 1000 requests/min per ACCOUNT, shared by all its keys

COLUMNS = ["email", "status", "old_consoles", "target_user_id", "current_superuser", "current_default_role",
           "current_org_roles", "desired_org_roles", "groups", "notes"]


# ── HTTP ──────────────────────────────────────────────────────────────────────
# runZero returns 429 for two different reasons:
#   * "account request rate exceeded" - the ACCOUNT's request rate (1000/min, burst 100, shared by
#     every API key and integration on that account). Carries Retry-After. Waiting fixes it.
#   * "rate limit exceeded" - this API KEY's daily allowance, reset at 00:00 UTC. Carries
#     X-API-Usage-Remaining: 0. Waiting a few seconds does nothing; another key does.
# Self-hosted consoles have neither unless configured.

class APIError(Exception):
    def __init__(self, method, url, status, text):
        super().__init__("%s %s -> HTTP %s: %s" % (method, url, status, text))
        self.status = status


USAGE = {}   # api base -> latest X-API-Usage-* figures seen for the key used there


def header_int(headers, name):
    try:
        return int(headers.get(name, ""))
    except (TypeError, ValueError):
        return None


def note_usage(base, headers):
    today = header_int(headers, "X-API-Usage-Today")
    if today is not None:
        USAGE[base] = {"today": today, "limit": header_int(headers, "X-API-Usage-Limit"),
                       "remaining": header_int(headers, "X-API-Usage-Remaining")}


def usage_text(base):
    u = USAGE.get(base)
    if not u or not u.get("limit"):
        return ""
    return "API key usage today: %d of %d (%d left, resets 00:00 UTC)" % (u["today"], u["limit"], u["remaining"] or 0)


def api(method, base, path, token, body=None):
    url = base + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": "Bearer " + token, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    failures, waited = 0, 0.0
    while True:
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                note_usage(base, resp.headers)
                raw = resp.read()
            return json.loads(raw.decode("utf-8")) if raw.strip() else None
        except urllib.error.HTTPError as e:
            note_usage(base, e.headers)
            text = e.read().decode("utf-8", "replace")[:300]
            failures += 1
            if e.code == 429 and e.headers.get("X-API-Usage-Remaining") is not None:
                raise APIError(method, url, e.code,
                               "this API key has used up its daily allowance (%s of %s requests today). It resets at "
                               "00:00 UTC - or create a new Account API key on this console, which has its own allowance."
                               % (e.headers.get("X-API-Usage-Today", "?"), e.headers.get("X-API-Usage-Limit", "?")))
            if e.code == 429:
                # The account is busy (other keys/integrations share its rate). Short, growing waits.
                wait = max(header_int(e.headers, "Retry-After") or 1, 1) * min(failures, 15) + random.uniform(0, 1)
                if waited + wait <= THROTTLE_WAIT_MAX:
                    print("\n        %s %s refused (account request rate) - waiting %.0fs" % (method, path, wait), end=" ")
                    time.sleep(wait)
                    waited += wait
                    continue
                text = "still refused after waiting %.0fs - the account's API request rate is saturated by other clients" % waited
            elif e.code in (500, 502, 503, 504) and failures < RETRIES:
                time.sleep(max(header_int(e.headers, "Retry-After") or 0, min(2 ** failures, 30)))
                continue
            if e.code in (401, 403):
                text += "  (is this an Account API key, CT-..., from THIS console?)"
            raise APIError(method, url, e.code, text)
        except (urllib.error.URLError, OSError) as e:
            failures += 1
            if failures < RETRIES:
                time.sleep(min(2 ** failures, 30))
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


def api_base(url):
    return str(url or "https://console.runzero.com").rstrip("/") + "/api/v1.0"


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
    """(highest built-in org role or None, other role names seen, flags) for a user on an OLD console."""
    if user.get("client_admin"):
        return "admin", set(), ["superuser"]
    seen = [norm(user.get("org_default_role"))]
    seen += role_map(user.get("org_roles")).values()
    seen += role_map(user.get("effective_access")).values()
    best = highest(seen)
    others = {r for r in seen if r not in ORG_ROLES and r not in NO_ACCESS}
    flags = ["custom role %r not carried over" % r for r in sorted(others) if r != "billing"]
    if best is None and not others:
        flags.append("no organisation access")
    return best, others, flags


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
    sys.exit("Target console has %d active organisations named %r - rename them so \"target_org\" matches exactly one."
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


# ── main ──────────────────────────────────────────────────────────────────────

def main():
    USAGE.clear()
    apply = not DRY_RUN
    only = {norm(e) for e in ONLY_EMAILS if norm(e)}
    protected = {norm(e) for e in PROTECTED_EMAILS}

    sources = [dict(s) for s in SOURCES if norm(s.get("token"))]
    if not sources:
        sys.exit("No source API keys filled in. Edit the SOURCES block at the top of this script first.")
    for s in sources:
        s["console"] = str(s.get("console") or "").strip()
        s["target_org"] = str(s.get("target_org") or "").strip()
        if not s["console"] or not s["target_org"]:
            sys.exit("Every entry in SOURCES needs a non-empty \"console\" label and \"target_org\" name.")
    labels = [norm(s["console"]) for s in sources]
    if len(set(labels)) != len(labels):
        sys.exit("Every entry in SOURCES needs a unique \"console\" label.")
    target_token = os.environ.get("RZ_TARGET_TOKEN", "").strip() or str(TARGET.get("token") or "").strip()
    if not target_token:
        sys.exit("No TARGET token. Fill in TARGET[\"token\"] or export RZ_TARGET_TOKEN.")
    tbase = api_base(TARGET.get("url"))
    # A console migrated to a dedicated instance keeps its API keys, so a source and the
    # target may legitimately share a key - the URL is then the only thing telling them apart.
    for s in sources:
        s["base"] = api_base(s.get("url"))
        s["token"] = str(s["token"]).strip()
        if s["token"] != target_token:
            continue
        if norm(s["base"]) == norm(tbase):
            sys.exit("TARGET is the same console as source %r (same URL and API key). "
                     "TARGET must point at the NEW console." % s["console"])
        print("Note    TARGET shares its API key with source %r - fine if the new console was migrated "
              "from it; the URLs (%s vs %s) are what keep them apart." % (s["console"], s["base"], tbase))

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
        s["org"] = find_target_org(t_orgs, s["target_org"])
        print("        %-20s -> target organisation %r (%s)" % (s["console"], s["org"].get("name"), s["org"]["id"]))
    print("        %d users, %d organisations" % (len(t_users), len(t_orgs)))
    if usage_text(tbase):
        print("        " + usage_text(tbase))

    # ── source consoles ──
    desired = {}    # email -> {target org id: role}
    found_in = {}   # email -> ["old console A: superuser", ...]
    flags = {}      # email -> ["old console A: custom role ...", ...]
    billing = set() # emails that held the billing role on an old console
    custom = set()  # emails that held a custom role on an old console
    for s in sources:
        base = s["base"]
        print("Source  %-20s reading users ..." % s["console"], end=" ")
        try:
            users = api_list(base, "/account/users", s["token"])
            orgs = api_list(base, "/account/orgs", s["token"])
        except APIError as e:
            sys.exit("\nSource console %r failed: %s" % (s["console"], e))
        s_org_name = {str(o["id"]): o.get("name", "") for o in orgs if o.get("id")}
        oid = str(s["org"]["id"])
        for u in users:
            email = norm(u.get("email"))
            if not email:
                continue
            best, others, fl = source_access(u)
            found_in.setdefault(email, []).append("%s: %s" % (s["console"], describe_source(u, s_org_name)))
            flags.setdefault(email, []).extend("%s: %s" % (s["console"], f) for f in fl)
            if "billing" in others:
                billing.add(email)
            if others - {"billing"}:
                custom.add(email)
            if best:
                want = desired.setdefault(email, {})
                if oid not in want or rank(best) < rank(want[oid]):
                    want[oid] = best
        print("%d users" % len(users))
        if usage_text(base):
            print("        " + usage_text(base))

    # ── plan ──
    rows, changes = [], []
    for email in sorted(found_in):
        tu = t_by_email.get(email)
        want = desired.get(email, {})
        # Billing is account-wide: kept as the default role only next to an organisation role.
        want_default = "billing" if want and email in billing else "none"
        notes = list(flags.get(email, []))
        groups = sorted(g.get("name", "") for g in (tu or {}).get("groups") or [] if isinstance(g, dict))
        if groups:
            notes.append("in groups: %s (group-granted access is not changed by this script)" % ", ".join(groups))
        cur_roles = role_map(tu.get("org_roles")) if tu else {}
        cur_default = (norm(tu.get("org_default_role")) or "none") if tu else ""
        if email in protected:
            status = "protected"
        elif tu is None:
            status = "missing_on_target"
        elif not want and email in custom:
            status = "skipped"
            notes.append("only a custom role on the old console - review by hand")
        elif not want and email in billing:
            status = "skipped"
            notes.append("billing-only on the old console (billing is account-wide here) - review by hand")
        elif not tu.get("client_admin") and cur_default == want_default and cur_roles == want:
            status = "ok"
        elif only and email not in only:
            status = "change_filtered"
        else:
            status = "change"
            if not want:
                notes.append("no access on any old console - all access removed on the new console")
            elif want_default == "billing":
                notes.append("billing kept as the default role (account-wide on the new console)")
            body = {"client_admin": False, "org_default_role": want_default,
                    "org_roles": dict({o: "none" for o in cur_roles if o not in want}, **want)}
            changes.append({"email": email, "user": tu, "want": want, "want_default": want_default, "body": body})
        rows.append({
            "email": email, "status": status, "old_consoles": " ; ".join(found_in[email]),
            "target_user_id": (tu or {}).get("id", ""),
            "current_superuser": ("yes" if tu.get("client_admin") else "no") if tu else "",
            "current_default_role": cur_default,
            "current_org_roles": roles_text(cur_roles, t_org_name),
            "desired_org_roles": roles_text(want, t_org_name) + (" (default: billing)" if want_default == "billing" else ""),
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
    out = REPORT_DIR or "runzero_user_permissions_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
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
        print("\nDRY RUN - nothing was changed. Set DRY_RUN = False and run again to make the %d change(s)." % len(changes))
        return
    if not remaining:
        sys.exit("\nREFUSING to apply: the target would be left with no superuser. "
                 "Add at least one account to PROTECTED_EMAILS.")
    left = (USAGE.get(tbase) or {}).get("remaining")
    if left is not None and left < len(changes) + 1:
        sys.exit("\nREFUSING to apply: the TARGET key has %d requests left today but this run needs about %d. "
                 "Create a new Account API key on the target console (each key has its own daily allowance) "
                 "or wait until 00:00 UTC." % (left, len(changes) + 1))
    if not SKIP_CONFIRMATION:
        print("\nAbout to PATCH %d user(s) on %s." % (len(changes), tbase))
        if input("  Type 'yes' to continue: ").strip().lower() != "yes":
            sys.exit("Aborted.")

    # ── apply ──
    failed = 0
    for i, c in enumerate(changes):
        r = by_email[c["email"]]
        if i:
            time.sleep(WRITE_PAUSE)
        try:
            api("PATCH", tbase, "/account/users/" + str(c["user"]["id"]), target_token, c["body"])
            r["status"] = "changed"
            print("changed  %s" % c["email"])
        except APIError as e:
            failed += 1
            r["status"] = "failed"
            r["notes"] = (r["notes"] + " ; " if r["notes"] else "") + "PATCH failed: %s" % e
            print("FAILED   %s: %s" % (c["email"], e))
            if e.status == 429:
                print("Stopping here - the remaining users are untouched. Re-run later; users already fixed will report ok.")
                break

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
        if (norm(u.get("org_default_role")) or "none") != c["want_default"]:
            problems.append("default role is %r" % (norm(u.get("org_default_role")) or "none"))
        if role_map(u.get("org_roles")) != c["want"]:
            problems.append("explicit roles are %s" % (roles_text(role_map(u.get("org_roles")), t_org_name) or "(none)"))
        expected = expected_effective(c["want"], t_orgs)
        # billing grants no organisation data access, so it never counts as extra access
        extra = {o: role for o, role in role_map(u.get("effective_access")).items()
                 if role != "billing" and (o not in expected or rank(role) < rank(expected[o]))}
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
