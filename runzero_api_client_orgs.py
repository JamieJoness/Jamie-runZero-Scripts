#!/usr/bin/env python3
"""
runzero_api_client_orgs.py

List the organisations a runZero API client can reach, then (optionally) pull inventory
for them with the same credential.

WHY
---
An API client whose grant names specific organisations is kept off the account API, so
GET /api/v1.0/account/orgs answers 403 for it and there is no REST call that lists the
organisations in its own grant. The MCP endpoint does have one: the list_organizations
tool returns exactly the organisations the credential can reach. This script calls it,
prints the list, and shows how to feed the ids into the export API.

WHAT IT DOES
------------
  1. POST /mcp  "initialize"              (HTTP basic auth: client id / client secret)
  2. POST /mcp  "tools/call" list_organizations   -> id, name, description, asset_count
  3. DELETE /mcp                           (ends the MCP session, tidy)
  4. Optionally: exchange the same credential for a REST token and export assets for
     every organisation found, in one call, using _oid=<id1>,<id2>,...

Each run costs three API usage units for the MCP part (one per session open, one per
tool call) plus whatever the optional export costs.

REQUIREMENTS
------------
  * Python 3.8+, standard library only.
  * The API client's grant needs "read" on Organizations (every built in role preset has
    it). For the export example it also needs "read" on Inventory.
  * MCP must be enabled for the account. If step 1 answers 403 "MCP access is disabled",
    ask runZero to switch it on, it is not a customer setting.

USAGE
-----
  Fill in CONSOLE_URL, CLIENT_ID and CLIENT_SECRET below, or export RZ_CLIENT_ID and
  RZ_CLIENT_SECRET, then:
      python3 runzero_api_client_orgs.py
"""

import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

# ============================================================
# CONFIGURATION
# ============================================================
CONSOLE_URL = "https://console.runzero.com"   # your console URL (EU: https://console-eu.runzero.com, or your dedicated instance)
CLIENT_ID = ""                 # API client ID, or export RZ_CLIENT_ID
CLIENT_SECRET = ""             # API client secret as shown when it was created, or export RZ_CLIENT_SECRET
EXPORT_EXAMPLE = False         # True = also export assets for the organisations found (see export_assets)
EXPORT_FIELDS = "id,organization_id,names,addresses,os,type"   # "" = every field
# ============================================================

TIMEOUT = 120
PROTOCOL_VERSION = "2025-06-18"


class APIError(Exception):
    pass


def basic_auth(client_id, client_secret):
    raw = ("%s:%s" % (client_id, client_secret)).encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def http(method, url, headers, body=None):
    """Return (status, headers, text). HTTP errors are returned, not raised."""
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return resp.status, resp.headers, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read().decode("utf-8", "replace")


def explain_http_error(status, text):
    msg = text.strip()
    try:
        msg = json.loads(text).get("error", msg)
    except (ValueError, AttributeError):
        pass
    hints = {
        401: "check the client id and secret, and that the API client has not expired",
        403: "the credential reached the console but was refused; see the message",
        429: "rate limited; wait and retry",
    }
    hint = hints.get(status, "")
    return "HTTP %d: %s%s" % (status, msg, (" (%s)" % hint if hint else ""))


# ── MCP ───────────────────────────────────────────────────────────────────────

def mcp_call(auth, method, params, req_id, session_id=None):
    """One JSON-RPC request to /mcp. Returns (session_id, response_dict)."""
    headers = {
        "Authorization": auth,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": PROTOCOL_VERSION,
    }
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    body = json.dumps({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}).encode("utf-8")
    status, resp_headers, text = http("POST", CONSOLE_URL.rstrip("/") + "/mcp", headers, body)
    if status >= 400:
        raise APIError("MCP %s failed: %s" % (method, explain_http_error(status, text)))

    sid = resp_headers.get("Mcp-Session-Id") or session_id

    # The reply is plain JSON unless the server upgraded to an event stream, in which
    # case the JSON-RPC response is the data: line whose id matches ours.
    if (resp_headers.get("Content-Type") or "").startswith("text/event-stream"):
        for line in text.splitlines():
            if line.startswith("data:"):
                try:
                    msg = json.loads(line[5:].strip())
                except ValueError:
                    continue
                if msg.get("id") == req_id:
                    return sid, msg
        raise APIError("MCP %s: no response for request %s in event stream" % (method, req_id))
    if not text.strip():
        return sid, {}
    return sid, json.loads(text)


def list_organizations(auth):
    """Return the organisations the API client can reach: [{id, name, description, asset_count}]."""
    sid, init = mcp_call(auth, "initialize", {
        "protocolVersion": PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {"name": "runzero_api_client_orgs", "version": "1.0"},
    }, req_id=1)
    if "error" in init:
        raise APIError("MCP initialize: %s" % init["error"].get("message", init["error"]))
    if not sid:
        raise APIError("MCP initialize: no Mcp-Session-Id header in the response")

    try:
        _, reply = mcp_call(auth, "tools/call", {"name": "list_organizations", "arguments": {}}, req_id=2, session_id=sid)
    finally:
        # Best effort: end the session so it does not linger in the ledger.
        http("DELETE", CONSOLE_URL.rstrip("/") + "/mcp", {"Authorization": auth, "Mcp-Session-Id": sid})

    if "error" in reply:
        raise APIError("list_organizations: %s" % reply["error"].get("message", reply["error"]))
    result = reply.get("result") or {}
    content = result.get("content") or []
    text = "".join(c.get("text", "") for c in content if c.get("type") == "text")
    if result.get("isError"):
        raise APIError("list_organizations: %s" % (text or "tool returned an error"))
    try:
        rows = json.loads(text).get("rows") or []
    except ValueError:
        raise APIError("list_organizations: unexpected reply: %s" % text[:300])
    return sorted(rows, key=lambda r: (r.get("name") or "").lower())


# ── REST (optional export example) ────────────────────────────────────────────

def rest_token(client_id, client_secret):
    """Exchange the client id and secret for a short lived REST bearer token."""
    body = urllib.parse.urlencode({
        "grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret,
    }).encode("utf-8")
    status, _, text = http("POST", CONSOLE_URL.rstrip("/") + "/api/v1.0/account/api/token",
                           {"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"}, body)
    if status >= 400:
        raise APIError("token request failed: %s" % explain_http_error(status, text))
    return json.loads(text)["access_token"]


def export_assets(token, org_ids, fields=""):
    """Yield asset rows for the given organisations in one call. _oid takes a comma separated list;
    ids outside the client's grant are dropped silently, so pass the list from list_organizations."""
    params = {"_oid": ",".join(org_ids)}
    if fields:
        params["fields"] = fields
    url = CONSOLE_URL.rstrip("/") + "/api/v1.0/export/org/assets.jsonl?" + urllib.parse.urlencode(params)
    status, _, text = http("GET", url, {"Authorization": "Bearer " + token, "Accept": "application/x-ndjson"})
    if status >= 400:
        raise APIError("export failed: %s" % explain_http_error(status, text))
    for line in text.splitlines():
        if line.strip():
            yield json.loads(line)


# ── main ──────────────────────────────────────────────────────────────────────

def main():
    client_id = os.environ.get("RZ_CLIENT_ID", "").strip() or CLIENT_ID.strip()
    client_secret = os.environ.get("RZ_CLIENT_SECRET", "").strip() or CLIENT_SECRET.strip()
    if not client_id or not client_secret:
        sys.exit("Set CLIENT_ID and CLIENT_SECRET at the top of the script, or export RZ_CLIENT_ID and RZ_CLIENT_SECRET.")
    auth = basic_auth(client_id, client_secret)

    try:
        orgs = list_organizations(auth)
    except APIError as e:
        sys.exit(str(e))

    if not orgs:
        sys.exit("The API client can reach no organisations. Check its grant.")

    print("Organisations reachable by API client %s on %s\n" % (client_id, CONSOLE_URL))
    print("%-38s %-40s %10s" % ("ID", "NAME", "ASSETS"))
    for o in orgs:
        print("%-38s %-40s %10s" % (o.get("id", ""), (o.get("name") or "")[:40], o.get("asset_count", "")))
    org_ids = [o["id"] for o in orgs if o.get("id")]
    print("\n_oid=%s" % ",".join(org_ids))

    if not EXPORT_EXAMPLE:
        return

    try:
        token = rest_token(client_id, client_secret)
        per_org = {}
        for row in export_assets(token, org_ids, EXPORT_FIELDS):
            per_org[row.get("organization_id", "?")] = per_org.get(row.get("organization_id", "?"), 0) + 1
    except APIError as e:
        sys.exit(str(e))
    names = {o["id"]: o.get("name", "") for o in orgs}
    print("\nExported assets per organisation:")
    for oid, n in sorted(per_org.items(), key=lambda kv: names.get(kv[0], kv[0]).lower()):
        print("  %-40s %8d" % (names.get(oid, oid)[:40], n))


if __name__ == "__main__":
    main()
