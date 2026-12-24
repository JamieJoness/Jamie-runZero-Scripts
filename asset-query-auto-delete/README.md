# Asset Query Auto-Delete

A runZero custom integration that deletes every asset matching a search query. Schedule it (for example daily) to keep stale or unwanted assets out of the inventory without manual clean-up.

It does not import any assets. Each run:

1. Exports every asset that matches the query, using the paged asset export.
2. Lists the matches in the task log (asset id, first address, first hostname; the first 200 are listed and the rest are counted).
3. Deletes the matches with the bulk asset delete API, 500 at a time.

> **Deletion is permanent.** Test the query on the Assets page first, and run once with **Dry run** turned on before scheduling it.

## Example

To remove offline assets from one custom integration that have not been seen for a day and whose hostname contains a given string:

```
alive:f AND (custom_integration:My-integration-name AND last_seen:>24hours AND hostnames:HOST-PREFIX)
```

`custom_integration:` accepts the integration's name or its id. If runZero does not recognise the name, the query is rejected and the run ends in error without deleting anything.

## Setup

1. Create an **Organization API token** for the organization you want to clean up. An export-only token cannot delete assets.
2. In runZero, add a new custom integration script and paste in `asset-query-auto-delete.star` (see [Custom integration scripts](https://www.runzero.com/docs/custom-integration-scripts/)).
3. Create a credential for it and fill in the parameters below.
4. Create a task using that integration, run it once with **Dry run** on, check the task log, then turn dry run off and set the schedule (for example, daily).

## Parameters

| Parameter | Required | Default | Notes |
| --- | --- | --- | --- |
| `url` | yes | `https://console.runzero.com` | Use `https://console-eu.runzero.com` for the EU region, or your own console address if self-hosted. |
| `org_api_token` | yes | | Organization API token. Stored encrypted, never logged. |
| `search` | yes | | The asset search query. An empty query is refused, because it would match every asset. |
| `max_deletes` | no | `1000` | If more assets match than this, nothing is deleted and the run ends in error. Set `0` for no limit. |
| `dry_run` | no | `false` | List the matches without deleting anything. |

The standard HTTP and TLS options (timeout, proxy, certificate checks) are also available.

## Behaviour and limits

- **All or nothing on the export.** If any export page fails (after automatic retries for 429 and 5xx responses), the run ends in error before anything is deleted, so a partial match list is never acted on.
- **Safety limit.** `max_deletes` stops a mistyped query from wiping a large part of the inventory. On the first run after setting this up, there may be a backlog larger than the limit; raise it for that run, then set it back.
- **Delete failures.** If a delete batch fails, the run carries on with the other batches and ends in error, saying how many assets were deleted.
- **Duplicate or malformed export rows** are handled: a repeated asset id is deleted once, and a row with no id is skipped and counted in the log.
- **Timing.** The query is evaluated when the task runs, so relative terms like `last_seen:>24hours` are relative to the run time.
- **Scope.** Only the organization that owns the API token is affected.

## Testing

Fixture scenarios in `tests/fixtures/` cover: two-page export, duplicate rows, a row with no id, two similar assets, dry run, empty result, a rejected token (401), a rejected query (400), an export page failing mid-walk, rate limiting (429), the `max_deletes` limit, a failed delete, and batching of 1,200 deletes into three requests. `tests/gen_fixtures.py` regenerates them.

```bash
python3 tests/gen_fixtures.py
RUNZERO_SCANNER=/path/to/runzero-cli python3 tests/run.py
```

`tests/run.py` uses the fixture harness from the [runzero-custom-integrations](https://github.com/runZeroInc/runzero-custom-integrations) repository; set `RUNZERO_CUSTOM_INTEGRATIONS` if it is not checked out beside this repository.

## Standalone Python version

`asset_query_auto_delete.py` does the same job outside runZero, for example from cron or Windows Task Scheduler. It needs Python 3.8 or later and only the standard library.

1. Edit the settings at the top of the file: `CONSOLE_URL`, `ORG_API_TOKEN`, `SEARCH_QUERY` and `MAX_DELETES` (same meaning as the integration parameters above). `VERIFY_TLS`, `CA_BUNDLE` (for a self-hosted console with a private CA) and `LOG_FILE` are optional.
2. Because the token is in the file, make it readable only by the account that runs it (for example `chmod 600 asset_query_auto_delete.py`).
3. Run it once by hand and check the output, then schedule it. For example, daily at 02:00 with cron:

   ```
   0 2 * * * /usr/bin/python3 /opt/runzero/asset_query_auto_delete.py
   ```

It behaves like the integration: the export must complete before anything is deleted, `MAX_DELETES` stops a run that matches too much, failed delete batches are reported, and the token is never logged. It exits with status `0` on success and `1` on any failure, so a scheduler can alert on it. A proxy can be set with the standard `HTTPS_PROXY` environment variable. There is no dry run option; test the query on the Assets page instead.

Tests: `python3 tests/test_python_script.py` (23 cases against a local mock server: paging, duplicates, missing ids, 401, 400, non-JSON responses, a page failing mid-walk, a repeated `next_key`, the page limit, rate limiting, dropped connections, the delete limit, failed and retried deletes, and batching).

## Documentation

- [runZero API](https://www.runzero.com/docs/leveraging-the-api/): asset export (`GET /api/v1.0/export/org/assets.json` with `search`, `fields`, `page_size` and `start_key`) and bulk delete (`POST /api/v1.0/org/assets/bulk/delete` with `{"asset_ids": [...]}`).
- [Custom integration scripts](https://www.runzero.com/docs/custom-integration-scripts/)
- [Search query syntax](https://www.runzero.com/docs/search-query-syntax/) and [asset search keywords](https://www.runzero.com/docs/search-query-assets/)
