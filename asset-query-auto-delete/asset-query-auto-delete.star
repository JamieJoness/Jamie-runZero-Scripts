# runZero custom integration: delete every asset that matches a search query.
# Run it as a scheduled task (for example daily) to keep stale assets out of
# the inventory. It reports no assets of its own.

CONFIG = {
    "id": "asset-query-auto-delete",
    "name": "Asset Query Auto-Delete",
    "type": "internal",
    "description": "Deletes every asset in the organization that matches a runZero asset search query.",
    "version": "1",
    "maturity": "beta",
    "minVersion": "5.1.260818.0",
    # The export walk is 1,000 assets a page, so this allows 1,000,000 matches.
    "maxPages": 1000,
    "params": [
        {
            "key": "url",
            "label": "runZero console URL",
            "type": "url",
            "required": True,
            "default": "https://console.runzero.com",
            "description": "Use https://console-eu.runzero.com for the EU region, or your own console address if you are self-hosted.",
        },
        {
            "key": "org_api_token",
            "label": "runZero organization API token",
            "type": "secret",
            "required": True,
        },
        {
            "key": "search",
            "label": "Asset search query",
            "type": "string",
            "required": True,
            "description": "Every asset that matches this query is deleted. Test it on the Assets page first.",
        },
        {
            "key": "max_deletes",
            "label": "Maximum assets to delete in one run",
            "type": "int",
            "required": False,
            "default": 1000,
            "min": 0,
            "description": "If the query matches more assets than this, the run deletes nothing and ends in error. Set 0 to remove the limit.",
        },
        {
            "key": "dry_run",
            "label": "Dry run (list matches, delete nothing)",
            "type": "bool",
            "required": False,
            "default": False,
        },
    ],
    "includes": {
        "tls_": OPTIONS_TLS,
        "http_": OPTIONS_HTTP,
    },
}

load("http", "get_json", "post_json", "bearer")
load("kwargs", "get_string", "get_int", "get_bool", "get_url_base", "get_http_options")
load("coerce", "as_text", "as_list", "dicts")

EXPORT_PATH = "/api/v1.0/export/org/assets.json"
DELETE_PATH = "/api/v1.0/org/assets/bulk/delete"
PAGE_SIZE = 1000
DELETE_BATCH = 500
# Assets listed one by one in the task log; the rest are counted.
LOG_LIMIT = 200


def describe(asset):
    addresses = as_list(asset.get("addresses"))
    names = as_list(asset.get("names"))
    parts = []
    if addresses:
        parts.append(as_text(addresses[0]))
    if names:
        parts.append(as_text(names[0]))
    return " ".join([p for p in parts if p]) or "(no address or name)"


def export_matches(base_url, search, options):
    """Return every matching asset as {id, addresses, names}, walking all pages.

    Any page that fails ends the run before anything is deleted, so a partial
    export can never be mistaken for the full match set.
    """
    matches = []
    seen = {}
    skipped = 0
    start_key = ""
    p = pager("assets")
    while p.next():
        params = {
            "search": search,
            "fields": "id,addresses,names",
            "page_size": str(PAGE_SIZE),
        }
        if start_key:
            params["start_key"] = start_key
        data, err = get_json(base_url + EXPORT_PATH, params = params, timeout = 600, **options)
        if err:
            if err.startswith("status 401") or err.startswith("status 403"):
                print("asset-query-auto-delete: use an organization API token for the organization you want to clean up")
            if err.startswith("status 400"):
                print("asset-query-auto-delete: check the search query on the Assets page; runZero rejected it")
            fail("asset-query-auto-delete: could not export matching assets (page {}): {}".format(p.page, err))

        # With page_size set the export answers {"assets": [...], "next_key": "..."}.
        # A bare array is the unpaged shape, and is the whole result.
        if type(data) == "list":
            rows = data
            start_key = ""
        elif type(data) == "dict":
            rows = data.get("assets")
            start_key = as_text(data.get("next_key"))
        elif data == None:
            rows = []
            start_key = ""
        else:
            fail("asset-query-auto-delete: unexpected export response on page {}".format(p.page))

        for asset in dicts(rows):
            asset_id = as_text(asset.get("id"))
            if not asset_id:
                skipped += 1
                continue
            if asset_id in seen:
                continue
            seen[asset_id] = True
            matches.append(asset)

        if not start_key:
            break

    if skipped:
        print("asset-query-auto-delete: skipped {} export row(s) with no asset id".format(skipped))
    return matches


def main(*args, **kwargs):
    base_url = get_url_base(kwargs, "url")
    if not base_url:
        fail("asset-query-auto-delete: the runZero console URL is missing or invalid")
    token = get_string(kwargs, "org_api_token")
    if not token:
        fail("asset-query-auto-delete: the organization API token is missing")

    # An empty search matches every asset in the organization.
    search = get_string(kwargs, "search").strip()
    if not search:
        fail("asset-query-auto-delete: the search query is empty; refusing to run because it would match every asset")

    max_deletes = get_int(kwargs, "max_deletes", default = 1000)
    dry_run = get_bool(kwargs, "dry_run", default = False)
    options = get_http_options(kwargs, headers = {
        "Authorization": bearer(token),
        "Accept": "application/json",
    })

    print("asset-query-auto-delete: console {}".format(base_url))
    print("asset-query-auto-delete: query {}".format(search))

    matches = export_matches(base_url, search, options)
    if not matches:
        print("asset-query-auto-delete: no assets match the query, nothing to delete")
        return None

    print("asset-query-auto-delete: {} asset(s) match the query".format(len(matches)))
    shown = 0
    for asset in matches:
        if shown >= LOG_LIMIT:
            print("  ... and {} more".format(len(matches) - shown))
            break
        print("  {}  {}".format(as_text(asset.get("id")), describe(asset)))
        shown += 1

    if max_deletes > 0 and len(matches) > max_deletes:
        fail("asset-query-auto-delete: {} assets match, which is more than the limit of {}; nothing was deleted. Check the query, then raise max_deletes if this is expected".format(
            len(matches), max_deletes))

    if dry_run:
        print("asset-query-auto-delete: dry run, {} asset(s) would be deleted".format(len(matches)))
        return None

    ids = [as_text(a.get("id")) for a in matches]
    deleted = 0
    failures = []
    for i in range(0, len(ids), DELETE_BATCH):
        batch = ids[i:i + DELETE_BATCH]
        # Only retry statuses that mean the request was not processed.
        _, err = post_json(base_url + DELETE_PATH, json = {"asset_ids": batch},
                           retry_on = [429, 503], timeout = 300, **options)
        if err:
            failures.append("batch {}: {}".format(i // DELETE_BATCH + 1, err))
            print("asset-query-auto-delete: delete batch {} failed: {}".format(i // DELETE_BATCH + 1, err))
            continue
        deleted += len(batch)

    print("asset-query-auto-delete: deleted {} of {} asset(s)".format(deleted, len(ids)))
    if failures:
        fail("asset-query-auto-delete: {} delete batch(es) failed after deleting {} asset(s): {}".format(
            len(failures), deleted, failures[0]))
    return None
