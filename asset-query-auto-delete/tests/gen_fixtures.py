"""Regenerate tests/fixtures/*.json for asset-query-auto-delete.

The response shapes follow the runZero API: GET /api/v1.0/export/org/assets.json
with page_size answers {"assets": [...], "next_key": "..."} (next_key is "" on the
last page), and POST /api/v1.0/org/assets/bulk/delete answers 204 with no body.
All asset data here is made up.

    python3 tests/gen_fixtures.py
"""
import json, os

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
os.makedirs(OUT, exist_ok=True)

SCRIPT = "asset-query-auto-delete/asset-query-auto-delete.star"
TOKEN = "OTfixture0000000000000000000000000"
QUERY = "alive:f AND (custom_integration:Example-integration AND last_seen:>24hours AND hostnames:EXAMPLE-HOST)"
EXPORT = "/api/v1.0/export/org/assets.json"
DELETE = "/api/v1.0/org/assets/bulk/delete"


def aid(n):
    return "11111111-aaaa-4bbb-8ccc-%012d" % n


def row(n, ip, name):
    return {"id": aid(n), "addresses": [ip], "names": [name]}


def page(rows, next_key=""):
    return {"status": 200, "json": {"assets": rows, "next_key": next_key}}


def export_route(responses, query=None, exhausted="error"):
    m = {"method": "GET", "path": EXPORT}
    if query:
        m["query_contains"] = query
    return {"name": "export", "match": m, "responses": responses, "when_exhausted": exhausted}


def delete_route(responses, exhausted="error"):
    return {"name": "bulk delete", "match": {"method": "POST", "path": DELETE},
            "responses": responses, "when_exhausted": exhausted}


NO_CONTENT = {"status": 204, "text": ""}


def kwargs(**extra):
    k = {"url": "$BASE", "org_api_token": TOKEN, "search": QUERY}
    k.update({key: str(v).lower() if isinstance(v, bool) else str(v) for key, v in extra.items()})
    return k


def scenario(name, description, kw, routes, expect):
    return {
        "name": name,
        "integration": "asset-query-auto-delete",
        "script": SCRIPT,
        "description": description,
        "kwargs": kw,
        "routes": routes,
        "default_response": {"status": 404, "text": "no fixture route"},
        "expect": dict({"asset_count": 0}, **expect),
    }


S = []

# Two pages joined by next_key. Page 2 repeats asset 2 (must be deleted once),
# carries a row with no id (skipped), and asset 4 shares a name prefix and a
# neighbouring IP with asset 3 (both must be deleted, as separate ids).
P1 = [row(1, "10.0.0.1", "example-host-01"), row(2, "10.0.0.2", "example-host-02")]
P2 = [row(2, "10.0.0.2", "example-host-02"), {"addresses": ["10.0.0.9"], "names": ["no-id"]},
      row(3, "10.0.0.3", "example-host-03"), row(4, "10.0.0.30", "example-host-030")]
S.append(scenario(
    "happy-paged",
    "Walks two export pages via next_key/start_key, de-duplicates a repeated row, skips a row with no id, keeps two similar assets distinct, then deletes all four ids in one bulk request that answers 204.",
    kwargs(),
    [{"name": "export page 2", "match": {"method": "GET", "path": EXPORT, "query_contains": "start_key=" + aid(2)},
      "responses": [page(P2)], "when_exhausted": "error"},
     export_route([page(P1, aid(2))]),
     delete_route([NO_CONTENT])],
    {
        "request_count": 3,
        "requests_include": [
            {"method": "GET", "path": EXPORT, "query_contains": "search=alive%3Af", "header_contains": "Bearer " + TOKEN},
            {"method": "GET", "path": EXPORT, "query_contains": "fields=id%2Caddresses%2Cnames"},
            {"method": "GET", "path": EXPORT, "query_contains": "start_key=" + aid(2)},
            {"method": "POST", "path": DELETE, "body_contains": aid(1)},
            {"method": "POST", "path": DELETE, "body_contains": aid(3)},
            {"method": "POST", "path": DELETE, "body_contains": aid(4)},
        ],
        "log_contains": ["4 asset(s) match the query", "skipped 1 export row(s) with no asset id",
                         "deleted 4 of 4 asset(s)", aid(4) + "  10.0.0.30 example-host-030"],
    },
))

S.append(scenario(
    "dry-run",
    "dry_run lists the matches and never calls bulk delete.",
    kwargs(dry_run=True),
    [export_route([page(P1)]), delete_route([NO_CONTENT])],
    {"request_count": 1, "requests_absent": [{"method": "POST"}],
     "log_contains": ["dry run, 2 asset(s) would be deleted"]},
))

S.append(scenario(
    "empty",
    "No matches is a successful run that deletes nothing.",
    kwargs(),
    [export_route([page([])]), delete_route([NO_CONTENT])],
    {"request_count": 1, "requests_absent": [{"method": "POST"}],
     "log_contains": ["no assets match the query, nothing to delete"]},
))

S.append(scenario(
    "auth-failure",
    "A rejected token ends the task in error before anything is deleted.",
    kwargs(),
    [export_route([{"status": 401, "json": {"error": "unauthorized"}}], exhausted="repeat_last"),
     delete_route([NO_CONTENT])],
    {"error_contains": ["status 401"], "requests_absent": [{"method": "POST"}],
     "log_contains": ["use an organization API token"]},
))

S.append(scenario(
    "bad-query",
    "A query runZero rejects (400) ends the task in error and deletes nothing.",
    kwargs(),
    [export_route([{"status": 400, "json": {"error": "invalid search query"}}], exhausted="repeat_last"),
     delete_route([NO_CONTENT])],
    {"error_contains": ["status 400"], "requests_absent": [{"method": "POST"}]},
))

S.append(scenario(
    "page-fails-mid-walk",
    "Page 2 keeps failing with 500 after retries: the run ends in error and nothing from page 1 is deleted, because a partial match set must never be acted on.",
    kwargs(),
    [{"name": "export page 2", "match": {"method": "GET", "path": EXPORT, "query_contains": "start_key="},
      "responses": [{"status": 500, "text": "boom"}], "when_exhausted": "repeat_last"},
     export_route([page(P1, aid(2))]),
     delete_route([NO_CONTENT])],
    {"error_contains": ["page 2", "status 500"], "requests_absent": [{"method": "POST"}]},
))

S.append(scenario(
    "rate-limited",
    "The export is rate limited once (429 with Retry-After) and then answers; the run completes.",
    kwargs(),
    [export_route([{"status": 429, "headers": {"Retry-After": "1"}, "text": ""}, page(P1)]),
     delete_route([NO_CONTENT])],
    {"request_count": 3, "log_contains": ["deleted 2 of 2 asset(s)"]},
))

S.append(scenario(
    "over-limit",
    "More matches than max_deletes: the run ends in error and deletes nothing.",
    kwargs(max_deletes=1),
    [export_route([page(P1)]), delete_route([NO_CONTENT])],
    {"error_contains": ["more than the limit of 1"], "requests_absent": [{"method": "POST"}]},
))

S.append(scenario(
    "delete-fails",
    "The bulk delete answers 500: the run ends in error and says nothing was deleted.",
    kwargs(),
    [export_route([page(P1)]), delete_route([{"status": 500, "json": {"error": "removal failed"}}], exhausted="repeat_last")],
    {"error_contains": ["delete batch(es) failed after deleting 0 asset(s)"],
     "log_contains": ["deleted 0 of 2 asset(s)"]},
))

# 1,200 matches: three delete batches of 500, 500 and 200.
BIG = [row(n, "10.1.%d.%d" % (n // 250, n % 250 + 1), "bulk-%04d" % n) for n in range(1, 1201)]
S.append(scenario(
    "batched-delete",
    "1,200 matches over two export pages are deleted in three bulk requests (500, 500, 200), with the log listing capped.",
    kwargs(max_deletes=0),
    [{"name": "export page 2", "match": {"method": "GET", "path": EXPORT, "query_contains": "start_key="},
      "responses": [page(BIG[1000:])], "when_exhausted": "error"},
     export_route([page(BIG[:1000], aid(1000))]),
     delete_route([NO_CONTENT, NO_CONTENT, NO_CONTENT])],
    {"request_count": 5,
     "requests_include": [{"method": "POST", "path": DELETE, "body_contains": aid(1)},
                          {"method": "POST", "path": DELETE, "body_contains": aid(501)},
                          {"method": "POST", "path": DELETE, "body_contains": aid(1200)}],
     "log_contains": ["1200 asset(s) match the query", "... and 1000 more", "deleted 1200 of 1200 asset(s)"]},
))

for s in S:
    with open(os.path.join(OUT, s["name"] + ".json"), "w") as f:
        json.dump(s, f, indent=2)
        f.write("\n")
print("wrote %d scenarios to %s" % (len(S), OUT))
