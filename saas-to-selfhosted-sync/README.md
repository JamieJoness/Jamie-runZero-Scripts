# runZero SaaS to self-hosted task sync

`saas_to_selfhosted_sync.py` copies task data from one organisation in a runZero SaaS console
(`console.runzero.com`, `console-eu.runzero.com`, ...) into one organisation and site on a
self-hosted runZero console. It lists the processed tasks on the SaaS side, downloads each task's
data, and imports it into the self-hosted console through the same import path a manual
**Inventory -> Import** upload uses. The self-hosted console then processes the data into its own
inventory with its normal merge rules.

It moves **scan tasks** and, by default, **integration tasks** as well: custom integrations such
as Illumio Core, and built-in connectors such as CrowdStrike or Intune, whether they ran in the
runZero cloud or on an Explorer. Custom integration data needs one extra step on the self-hosted
console before it can be imported; see [Custom integration data](#custom-integration-data).

It is a plain Python script meant for cron or a similar scheduler. It needs Python 3.8 or newer
and the `requests` library, and nothing else. The Starlark integration in
[`runzero-task-sync/`](../runzero-task-sync) does a similar job from inside runZero as an
Explorer task; use that one when there is no host to run Python on, and this one when there is
and integration data has to come across too.

## How it works

Each run:

1. Checks both consoles answer with the configured tokens (`GET /org`), and resolves the target
   site by name or ID.
2. When integration syncing is on, lists the custom integrations visible on each console so SaaS
   integrations can be matched to self-hosted ones by name.
3. Lists processed tasks on the SaaS org with two searches, `type:scan` and `type:connector`,
   and keeps those whose timestamp falls in the last `HOURS_BACK` hours (24 by default). Two
   searches are needed because the console's `type:scan` search deliberately leaves out
   integration tasks that ran on an Explorer, while `type:connector` finds integration tasks
   wherever they ran. Recurring task definitions (which hold no data) are skipped.
4. Drops any task already recorded in the state file, so re-runs and overlapping windows never
   import the same task twice.
5. For each remaining task: downloads the data, re-stamps it if it came from a custom
   integration, and uploads it with `PUT /org/sites/{site_id}/import`, passing the original
   task name and description so the self-hosted task list reads like the SaaS one. The state
   file is written after every successful import, so an interrupted run loses nothing.

The SaaS org is never modified. Every call against it is a read-only `GET`.

## Where to run it

Any machine with Python that can reach **both** consoles over HTTPS. Nothing connects inbound to
the self-hosted console and nothing on the SaaS side needs to know it exists, so the natural
place is inside the network: the self-hosted console host itself, or any server next to it with
outbound access to the SaaS console. `TARGET_BASE_URL` is the self-hosted console's own address
as seen from that machine, with `/api/v1.0` appended, for example
`https://runzero.corp.example/api/v1.0`.

The SaaS certificate is always verified. If the self-hosted console uses a self-signed or
private-CA certificate, either add that CA to the trust store `requests` uses, or set
`VERIFY_TLS = False`, which disables verification for the self-hosted side only. To add the CA,
set `REQUESTS_CA_BUNDLE` to a PEM bundle that holds the **public roots plus the private CA**
(for example a copy of `certifi`'s `cacert.pem` with the CA appended). That variable applies to
the SaaS connection as well, so a bundle containing only the private CA would break it.

## Requirements

### runZero requirements

- A self-hosted console whose licence includes custom integrations, if custom integration data
  is to be synced. The import of scan data and built-in connector data needs no particular
  entitlement beyond a valid licence.
- For each custom integration being synced, a custom integration on the self-hosted console
  with the same name as the SaaS one, visible to the target organisation. Details below.
- Python 3.8+ and `requests` (`pip install requests`) on the machine running the script.

### API tokens

Both are **Organization API tokens** (`OT...`), one per console, generated under
**Organizations -> (the org) -> Edit organization -> Organization API tokens**.

- **SaaS source token**: reads `/org`, `/org/tasks`, `/org/tasks/{id}/data` and
  `/org/custom-integrations`. An export token (`ET...`) will not do: it only reaches the
  `/export` endpoints.
- **Self-hosted target token**: reads `/org`, `/org/sites` and `/org/custom-integrations`, and
  writes with `PUT /org/sites/{site_id}/import`, so it needs write access.

Keep the tokens out of the file. The script reads `RUNZERO_SOURCE_TOKEN` and
`RUNZERO_TARGET_TOKEN` from the environment (and optionally `RUNZERO_SOURCE_BASE_URL` and
`RUNZERO_TARGET_BASE_URL`), and environment values override whatever is set in the
configuration block.

## Configuration

Everything is set in the block at the top of the script.

| Setting | Default | Purpose |
| --- | --- | --- |
| `SOURCE_BASE_URL` | `https://console-eu.runzero.com/api/v1.0` | SaaS console API base. US tenants use `https://console.runzero.com/api/v1.0`. |
| `SOURCE_TOKEN` / `SOURCE_ORG_ID` | | SaaS org token. The org ID is only needed with an account-level token. |
| `TARGET_BASE_URL` | | Self-hosted console API base, including `/api/v1.0`. |
| `TARGET_TOKEN` / `TARGET_ORG_ID` | | Self-hosted org token, and optional org ID for account-level tokens. |
| `TARGET_SITE_NAME` / `TARGET_SITE_ID` | `Primary` | The one site every task is imported into. The ID wins when both are set. |
| `HOURS_BACK` | `24` | Window size. Run the script more often than this so a missed run leaves no gap. |
| `TIME_FIELD` | `created_at` | Which task timestamp the window is applied to: `created_at` (task start) or `updated_at` (processing finished). |
| `TASK_SEARCH` | `type:scan` | Tasks page search syntax for the scan tasks to consider, e.g. `type:scan site:HQ`. |
| `ONLY_PROCESSED` | `True` | Only consider tasks whose data has finished processing. Leave on; unprocessed tasks have nothing to download. |
| `SYNC_CONNECTOR_TASKS` | `True` | Also sync integration tasks. `False` restores scan-only behaviour. |
| `CONNECTOR_TASK_SEARCH` | `type:connector` | Which integration tasks to consider. `type:connector source:custom` limits it to custom integrations. |
| `CUSTOM_INTEGRATION_MAP` | `{}` | SaaS to self-hosted custom integration overrides, by name or UUID, for when the names differ. |
| `DRY_RUN` | `False` | List what would sync, and how each custom integration maps, without importing. |
| `VERIFY_TLS` | `True` | TLS verification of the self-hosted console only. |
| `USE_STATE_FILE` / `STATE_FILE` | `True` / `saas_to_selfhosted_sync_state.json` | Memory of synced task IDs. |
| `SAVE_SCAN_FILES` | `False` | Keep a local copy of each downloaded file in `scan_downloads/` (after re-stamping). |
| `LOG_FILE` / `LOG_LEVEL` | `saas_to_selfhosted_sync.log` / `INFO` | Log file (appended) and verbosity. `DEBUG` adds tracebacks for failures. |

The state file, log and `scan_downloads/` are written to the current working directory, so run
the script from its own folder. They are listed in this folder's `.gitignore` because they name
and, with `SAVE_SCAN_FILES`, contain customer data.

## Custom integration data

### Why it needs a step on the self-hosted side

runZero tags every custom integration record with the UUID of the custom integration that
produced it. When a console processes such records it looks that UUID up among its own custom
integrations, and if it is not there it logs that the integration has been deleted and discards
the records. Nothing fails; the import task simply produces no assets.

UUIDs are generated by each console when an integration is created, and the API offers no way
to create one with a chosen UUID. So the UUID in the SaaS data will never exist on the
self-hosted console on its own, and a straight copy of a custom integration task is silently
dropped. This is also why the previous version of this script, which only looked at scan tasks,
never brought an Illumio Core task across even when its data was perfectly good.

The script closes the gap by re-stamping the data before upload: it rewrites the integration
UUID in the task's config record and stamps `_custom-integration-id` on every result record
with the UUID of the matching self-hosted integration. Every result is stamped, not just the
config record, because the console processes large imports in batches (2000 records, or fewer
when a batch grows large) and starts doing so before the config record's parameters have been
applied to the task; a file relying on the config record alone could have its first batches
dropped. Records that belong to some other integration are left untouched. The
underscore-prefixed key is runZero's own convention for this and never shows up as an asset
attribute.

### Mapping SaaS integrations to self-hosted ones

1. On the self-hosted console, go to **Custom Integrations** and create one with the **same
   name** as the SaaS integration, for example `Illumio Core`. It needs no script, credential
   or schedule. It only has to exist, so the imported data has an owner, and it must be visible
   to the target organisation (global, or granted to that org).
2. That is all for integrations whose names match. The script lists `/org/custom-integrations`
   on both consoles and matches names case-insensitively.
3. If the names differ, or one of the consoles cannot list integrations, add an entry to
   `CUSTOM_INTEGRATION_MAP`. Keys identify the SaaS integration and values the self-hosted one,
   and either side can be a name or a UUID:

   ```python
   CUSTOM_INTEGRATION_MAP = {
       "Illumio Core": "Illumio Core (migrated)",
       "3f1c9a2e-8b47-4d0e-9c21-6a5d8e7f1b02": "7c0d4e11-2a9f-4b63-8e55-1f2a3b4c5d6e",
   }
   ```

A dry run prints one line per custom integration task showing the resolved mapping, or the
reason it could not be resolved. Check that before the first live run.

### What happens to an unmapped integration

The task is reported as failed with the reason (`no custom integration named 'X' on the
self-hosted console; create one with that name or add it to CUSTOM_INTEGRATION_MAP`), nothing
is downloaded, and the task is **not** written to the state file. Once the integration exists
on the self-hosted side the next run picks the task up on its own, as long as it is still inside
the window. The run's exit code is 1 so a scheduler can flag it.

### Consider running the integration natively instead

Replayed integration data is only as current as the SaaS run that produced it. When the source
system is reachable from the self-hosted console or one of its Explorers, it is usually better
to run the integration there directly: the prebuilt library (Illumio Core included) ships with
self-hosted content updates, the data is fresh, and no re-stamping is involved. The sync is
the right answer when the self-hosted side cannot reach the source system, or when a single
SaaS-side integration run is meant to feed both consoles.

## Running it

Preview first:

```bash
export RUNZERO_SOURCE_TOKEN=OT...   # SaaS org token
export RUNZERO_TARGET_TOKEN=OT...   # self-hosted org token
cd saas-to-selfhosted-sync
# set DRY_RUN = True in the script, then
python3 saas_to_selfhosted_sync.py
```

A dry run lists the tasks in the window, the type of each (`scan`, `connector`, or
`custom:<integration name>`), and the custom integration mapping it would apply. Set
`DRY_RUN = False` and run again to import.

Then schedule it more often than `HOURS_BACK`. Hourly with the default 24 hour window means a
run can be missed for most of a day without a gap, and the state file keeps the overlap from
importing anything twice:

```cron
# /etc/cron.d/runzero-sync   (tokens live in /opt/runzero-sync/.env, mode 0600)
0 * * * *  runzero  cd /opt/runzero-sync && . ./.env && /usr/bin/python3 saas_to_selfhosted_sync.py >> cron.out 2>&1
```

Exit codes: `0` everything imported (or nothing to do), `1` at least one task failed or a
preflight check failed, `2` the configuration is incomplete, `130` interrupted.

The log shows, per task, the download size, the re-stamp line for custom integration tasks
(`Re-stamped 412 record(s) from custom integration 'Illumio Core' (3f1c9a2e) to self-hosted
7c0d4e11 (matched self-hosted integration by name 'Illumio Core')`), and the import result,
followed by a summary line `Sync complete: N imported, N failed, out of N task(s)`.

## What it calls

Per run:

1. `GET <source>/org` and `GET <target>/org`: token and URL check.
2. `GET <target>/org/sites`: resolves `TARGET_SITE_NAME` or verifies `TARGET_SITE_ID`.
3. `GET <source>/org/custom-integrations` and `GET <target>/org/custom-integrations`: builds the
   name map. A `403` or `404` here is logged and tolerated; UUID entries in
   `CUSTOM_INTEGRATION_MAP` still work without it.
4. `GET <source>/org/tasks?status=processed&search=type:scan` and the same with
   `search=type:connector`.

Per task:

5. `GET <source>/org/tasks/{id}/data`, which answers with a redirect to a short-lived
   pre-signed object storage URL. That URL is fetched without the `Authorization` header,
   because the object store rejects the request otherwise. A JSON `{"url": ...}` envelope and a
   direct gzip body are handled too.
6. `PUT <target>/org/sites/{site_id}/import?name=<task name>&description=<task description>`
   with the gzip body, re-stamped first for custom integration tasks.

`_oid` is added to every call when `SOURCE_ORG_ID` or `TARGET_ORG_ID` is set, which is what an
account-level token needs.

## Validation

The test file stands in for both consoles in memory, so it needs no credentials, no network
and no packages beyond the standard library. It exercises the real control flow: both
searches, the name matching and both override styles, the re-stamping of cloud-run and
Explorer-run custom integration data, the skip-and-retry of an unmapped integration, the
byte-for-byte pass-through of scan and built-in connector data, the dry run, and the
scan-only mode. Run from the root of `Jamie-runZero-Scripts`:

```bash
python3 -B saas-to-selfhosted-sync/tests/test_saas_to_selfhosted_sync.py -v
```

## Known limits

- **Newest 1000 tasks per search.** `/org/tasks` returns at most the 1000 most recent matching
  tasks and never returns hidden tasks. With a 24 hour window this is rarely reached; for a
  one-off migration of a long history, run with a larger `HOURS_BACK` and narrower searches
  (`type:scan site:HQ`, `type:connector source:custom`) in several passes.
- **One target site.** Every task lands in `TARGET_SITE_NAME`, whatever site it belonged to on
  the SaaS side. The Starlark `runzero-task-sync` mirrors sites by name if that matters.
- **The state file is the only duplicate guard.** The import endpoint is not idempotent, so
  deleting the state file re-imports everything still in the window. Keep it with the script,
  and keep it when moving the script to another host.
- **"Exclude unknown assets" applies late.** If a SaaS custom integration task was configured
  to exclude assets it could not match, that setting travels in the data's config record, and
  on re-import the self-hosted console only applies it to the final processing batch. Expect
  new assets to be created for the earlier batches of a large task.
- **Built-in connector data is replayed as-is.** Sources with numeric IDs (CrowdStrike, Intune,
  Tenable, ...) need no mapping, but their attributes arrive exactly as the SaaS run collected
  them, and identity connector tasks may bring directory users and groups across with them.
- **Memory.** Each file is held in memory while it is downloaded, re-stamped and uploaded.
  Multi-hundred-megabyte task files need that much free memory on the host.

## Troubleshooting

- **A custom integration task is listed but never imported, and the log says the integration
  "cannot be imported".** Create a custom integration with that name on the self-hosted console
  (visible to the target org), or map it in `CUSTOM_INTEGRATION_MAP`. It is retried on the next
  run.
- **The import succeeds (HTTP 200) but the self-hosted task produces no assets.** The data's
  integration UUID was not recognised. Check the self-hosted task log for "integration ... has
  been deleted", confirm the mapping line in the sync log points at the right self-hosted UUID,
  and confirm that integration is visible to the target organisation.
- **`HTTP 403` from `/org/custom-integrations` on the self-hosted side.** The licence lacks the
  custom integrations entitlement. Scan and built-in connector tasks still sync; custom
  integration tasks cannot be imported at all on that licence.
- **`HTTP 401 Unauthorized` in the preflight.** Wrong token for that console, or an export (`ET`)
  token where an organisation (`OT`) token is needed.
- **`TARGET_SITE_NAME ... was not found`.** The message lists the sites the token can see; pick
  one or set `TARGET_SITE_ID`.
- **`SSLError` against the self-hosted console.** Trust the private CA through a full
  `REQUESTS_CA_BUNDLE` (public roots plus the private CA), or set `VERIFY_TLS = False` as a
  last resort.
- **Integration tasks are not being picked up at all.** Confirm `SYNC_CONNECTOR_TASKS` is `True`
  and that `CONNECTOR_TASK_SEARCH` still starts with `type:connector`; `type:scan` alone will
  never list them, even for integrations that ran on an Explorer.
