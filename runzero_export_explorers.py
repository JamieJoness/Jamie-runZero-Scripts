#!/usr/bin/env python3
"""
runZero Explorer export
=======================

Exports every EXPLORER registered to each runZero console listed below to a
CSV file, showing which organization and site it belongs to and whether it is
currently ONLINE (connected to the console) or OFFLINE.
Read-only: it only sends GET requests and changes nothing in any console.

HOW TO USE
----------
1. In EACH console, a superuser creates an Account API key:
     Account -> Account settings (https://console.runzero.com/account)
     -> Account API keys -> generate. The key starts with "CT".
   Organization API keys (OT...) only see one organization - an Account key
   is needed to list Explorers across every organization in one call.

2. Fill in the CONSOLES block below: a name of your choice plus that
   console's key, one line per console. Lines with an empty key are skipped.

3. Run:   python3 runzero_export_explorers.py
   (Python 3.6 or newer, no extra packages needed.)

OUTPUT  (folder runzero_explorers_export_<timestamp>, or OUTPUT_DIR if set)
------
  <name>_explorers.csv          one file per console, one row per Explorer
  all_consoles_explorers.csv    the same rows for every console in one file
  summary.csv                   one row per console + organization with
                                total / online / offline counts

Columns: console, organization, site, explorer_name, status, last_checkin,
os, arch, version, internal_ip, external_ip, created_at, explorer_id,
organization_id, site_id  (times are UTC).

"status" is exactly what the Explorers page shows: "online" when the Explorer
has a live connection to the console right now, "offline" otherwise.
"last_checkin" is when it last connected or disconnected, so you can tell a
briefly-restarting Explorer from one that has been gone for months.

Explorers that have been removed/forgotten are not returned by the API (same
as the Explorers page), so they never appear here.

COMPARING BEFORE AND AFTER A MIGRATION
--------------------------------------
Run this against the old console(s) before the move and against the new
console after. Compare summary.csv counts per organization, and match
individual Explorers on explorer_name + internal_ip (+ os/arch).
Do NOT match on explorer_id or organization_id: an Explorer that is
reassigned to a new organization re-registers and gets a new ID.
Only ONLINE Explorers can be reassigned remotely; offline ones stay behind
until they come back online or are reinstalled against the new console.

Do not commit this file with real keys in it.
"""

import csv
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone

# ============================================================
# EDIT THIS BLOCK
# ============================================================
CONSOLES = [
    {"name": "console-1", "token": ""},
    {"name": "console-2", "token": ""},
    {"name": "console-3", "token": ""},
    {"name": "console-4", "token": ""},
    {"name": "console-5", "token": ""},
    {"name": "console-6", "token": ""},
    {"name": "console-7", "token": ""},
]
CONSOLE_URL = "https://console.runzero.com"   # add "url": "https://..." to an entry to override per console
OUTPUT_DIR = ""                                # "" = ./runzero_explorers_export_<UTC timestamp>
# ============================================================

COLUMNS = ["console", "organization", "site", "explorer_name", "status", "last_checkin",
           "os", "arch", "version", "internal_ip", "external_ip", "created_at",
           "explorer_id", "organization_id", "site_id"]
SUMMARY_COLUMNS = ["console", "organization", "total", "online", "offline"]

NIL_UUID = "00000000-0000-0000-0000-000000000000"


def api_get(url, token):
    req = urllib.request.Request(url, headers={"Authorization": "Bearer " + token, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    if not isinstance(data, list):
        raise ValueError("unexpected response from %s" % url)
    return data


def fmt_ts(v):
    try:
        v = int(v or 0)
    except (TypeError, ValueError):
        return ""
    return datetime.fromtimestamp(v, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if v > 0 else ""


def lookup(names, obj_id):
    """Resolve an org/site id to its name; blank for unset ids, raw id if unknown."""
    obj_id = str(obj_id or "")
    if not obj_id or obj_id == NIL_UUID:
        return ""
    return names.get(obj_id, obj_id)


def explorer_row(console, a, org_names, site_names):
    return {
        "console": console,
        "organization": lookup(org_names, a.get("organization_id")),
        "site": lookup(site_names, a.get("site_id")),
        "explorer_name": a.get("name", ""),
        "status": "online" if a.get("connected") else "offline",
        "last_checkin": fmt_ts(a.get("last_checkin")),
        "os": a.get("os", ""),
        "arch": a.get("arch", ""),
        "version": a.get("version", ""),
        "internal_ip": a.get("internal_ip", ""),
        "external_ip": a.get("external_ip", ""),
        "created_at": fmt_ts(a.get("created_at")),
        "explorer_id": a.get("id", ""),
        "organization_id": a.get("organization_id", ""),
        "site_id": a.get("site_id", ""),
    }


def write_csv(path, rows, columns=COLUMNS):
    # utf-8-sig so Excel opens accented names correctly
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def summarise(rows):
    """One row per console + organization with total/online/offline counts."""
    counts = {}
    for r in rows:
        key = (r["console"], r["organization"])
        c = counts.setdefault(key, {"console": key[0], "organization": key[1], "total": 0, "online": 0, "offline": 0})
        c["total"] += 1
        c[r["status"]] += 1
    return [counts[k] for k in sorted(counts, key=lambda k: (k[0].lower(), k[1].lower()))]


def main():
    consoles = [c for c in CONSOLES if str(c.get("token") or "").strip()]
    if not consoles:
        sys.exit("No API keys filled in. Edit the CONSOLES block at the top of this script first.")
    names = [str(c.get("name") or "").strip() for c in consoles]
    if len(set(names)) != len(names) or "" in names:
        sys.exit("Every console in the CONSOLES block needs a unique, non-empty name.")

    out = OUTPUT_DIR or "runzero_explorers_export_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    os.makedirs(out, exist_ok=True)

    all_rows, failed = [], []
    for name, c in zip(names, consoles):
        base = str(c.get("url") or CONSOLE_URL).rstrip("/") + "/api/v1.0"
        token = str(c["token"]).strip()
        try:
            agents = api_get(base + "/account/agents", token)
            orgs = api_get(base + "/account/orgs", token)
            sites = api_get(base + "/account/sites", token)
        except urllib.error.HTTPError as e:
            why = ("key rejected - is it an Account API key (CT...) from this console?" if e.code in (401, 403)
                   else "HTTP %d from %s" % (e.code, base))
            print("%-15s FAILED: %s" % (name, why))
            failed.append(name)
            continue
        except (urllib.error.URLError, OSError, ValueError) as e:
            print("%-15s FAILED: %s (%s)" % (name, e, base))
            failed.append(name)
            continue

        org_names = {str(o["id"]): o.get("name", "") for o in orgs if isinstance(o, dict) and o.get("id")}
        site_names = {str(s["id"]): s.get("name", "") for s in sites if isinstance(s, dict) and s.get("id")}
        rows = sorted((explorer_row(name, a, org_names, site_names) for a in agents if isinstance(a, dict)),
                      key=lambda r: (r["organization"].lower(), r["explorer_name"].lower()))
        filename = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in name) + "_explorers.csv"
        write_csv(os.path.join(out, filename), rows)
        all_rows.extend(rows)
        online = sum(1 for r in rows if r["status"] == "online")
        print("%-15s %4d explorers (%d online, %d offline) -> %s"
              % (name, len(rows), online, len(rows) - online, filename))

    if all_rows:
        online = sum(1 for r in all_rows if r["status"] == "online")
        write_csv(os.path.join(out, "all_consoles_explorers.csv"), all_rows)
        summary = summarise(all_rows)
        write_csv(os.path.join(out, "summary.csv"), summary, SUMMARY_COLUMNS)
        print("\nPer organization:")
        for s in summary:
            print("  %-15s %-30s %4d total  %4d online  %4d offline"
                  % (s["console"], s["organization"][:30], s["total"], s["online"], s["offline"]))
        print("\n%d explorers (%d online, %d offline) from %d console(s) -> all_consoles_explorers.csv, summary.csv"
              % (len(all_rows), online, len(all_rows) - online, len(consoles) - len(failed)))
        print("Output folder: " + os.path.abspath(out))
    if failed:
        print("\nFailed: " + ", ".join(failed))
        sys.exit(1)


if __name__ == "__main__":
    main()
