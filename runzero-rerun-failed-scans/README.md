# Custom Integration: Rerun Failed Scans

## Overview

This integration looks back over the last day of scan tasks in a runZero organization and reruns
any scan that failed, with the same configuration it failed with, unless that scan has already
run again successfully (or is running again right now). It is meant to be scheduled once a day,
shortly after the day's scheduled scans have had their chance to run.

It reports no assets. Everything it does goes through the organization's own runZero API:

1. `GET /api/v1.0/org/tasks` with a task search for scan tasks that reached `error` in the lookback
   window, plus scan tasks the platform canceled because their Explorer never picked them up
   (`explorer unavailable`). Cancellations made by a person are never rerun.
2. For each failed scan, `GET /api/v1.0/org/tasks` again to look for a later run of the **same**
   scan: the recurring task's other children, reruns this script created earlier, and same-name
   same-site tasks on the same Explorer. If one of those completed, or is queued or running,
   nothing is created.
3. `GET /api/v1.0/export/org/tasks.json?search=id:<task>` to read the failed task's stored
   parameters in full. The task list redacts the selected scan credentials, SNMP communities and
   other sensitive values; the export does not.
4. `PUT /api/v1.0/org/sites/<site>/scan` to create a one-off scan with the failed task's targets,
   probes and probe options, rate limits, ports, tags, template link, grace period, and the same
   Explorer, Explorer group or hosted zone. The scan is created with its start time five minutes
   out, which holds it from being dispatched.
5. `PATCH /api/v1.0/org/tasks/<new task>` to apply whatever the scan endpoint does not take
   directly (the selected credentials, the maximum scan time) and to pull the start time to now,
   which releases the hold. If this step cannot be completed the held task is stopped rather than
   left to run with an incomplete configuration.

The new task keeps the failed task's name and description, with one line appended:

```
[rerun-failed-scans attempt=1 of=<failed task id> lineage=<recurring task id or original task id>]
```

That line is how a later run of this script recognises its own reruns, counts them, and finds
them through the task search.

## Requirements

### runZero Requirements

- Superuser access to the [Custom Integrations configuration](https://console.runzero.com/custom-integrations) in runZero.
- An Explorer (or hosted execution) that can reach the console URL.

### API Requirements

There is no third-party product here. The only credential is a runZero token.

- **runZero organization API token** (`org_api_token`): an **Organization API token** (`OT`) for
  the organization whose scans should be rerun. It needs task read and write access: the script
  reads `/org/tasks` and `/export/org/tasks.json`, and writes through `/org/sites/{id}/scan`,
  `/org/tasks/{id}` and `/org/tasks/{id}/stop`. An export token (`ET`) only reaches `/export`
  paths and cannot create scans. An account token works too if `org_id` is set.
- **runZero console URL** (`url`): defaults to `https://console.runzero.com`. Set it for a
  self-hosted console; TLS and HTTP options are available under the `tls_` and `http_` prefixes.

## Configuration Steps

1. **Create the token**
   - Go to **Organizations**, click the organization, then **Edit organization**, and generate a
     token under **organization API tokens**. Organization tokens begin with `OT`.

2. **Create the Credential for the Custom Integration**
   - Go to [runZero Credentials](https://console.runzero.com/credentials).
   - Select `Custom Integration Script Secrets`.
   - Fill in **runZero organization API token**. Leave the rest at their defaults for a first run,
     except **Dry run**, which is worth turning on once to see what the script would do.

3. **Create the Custom Integration**
   - Go to [runZero Custom Integrations](https://console.runzero.com/custom-integrations/new).
   - Add a Name and Icon (e.g. "Rerun Failed Scans").
   - Toggle `Enable custom integration script` and paste the script.
   - Click `Validate`, then `Save`.

4. **Create the Custom Integration Task**
   - Go to [runZero Ingest](https://console.runzero.com/ingest/custom/).
   - Select the Credential and Custom Integration created above.
   - Set the schedule to **daily**, at a time after the organization's scheduled scans normally
     finish or fail. If scans run at 02:00, 08:00 is a reasonable choice: by then a scan that
     could not start has been canceled by its grace period (4 hours by default).
   - Select the Explorer to run it from. Any Explorer that can reach the console works; the reruns
     themselves are created on the failed scans' own Explorers.
   - Click `Save`.

5. **Check the first run**
   - Open the task and read its log. Every decision is one line: which scans failed, which were
     skipped and why, which were rerun, and which parameters had to be applied through the
     second step. Turn **Dry run** off once it looks right.

## Parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `url` | `https://console.runzero.com` | The console to talk to. |
| `org_api_token` | required | Organization API token with task read and write access. |
| `org_id` | empty | Only needed with an account token; added as `_oid` to every call. |
| `lookback_hours` | `25` | A scan counts when it reached a failed status within this many hours (`updated_at`, which is when it failed). 25 rather than 24 so a daily schedule that starts a few minutes late never leaves a gap; overlap is harmless because a scan that already ran again is skipped. |
| `task_search_filter` | empty | Extra task search terms added to the failure query, in the Tasks page syntax, for example `name:"Nightly"` or `site:"HQ"`. Scopes the script to a subset of scans. |
| `include_explorer_unavailable` | `true` | Also treat tasks the platform canceled with `explorer unavailable` as failures. These are scheduled runs whose Explorer was not connected within the grace period. |
| `fallback_any_explorer` | `false` | When the failed scan's Explorer is still offline, create the rerun without naming an Explorer so the API picks any connected Explorer for the site. Off by default because a different Explorer may not reach the same networks. |
| `max_reruns_per_scan` | `3` | Reruns of one scan within the window before it is left alone. Counted from the markers this script writes. |
| `dry_run` | `false` | Log every decision, create nothing. |

## How the failed task is mapped onto the new scan

This is the part that has to be right for "the same scan" to mean the same scan, so it is spelled
out. The sources are the platform's own handlers: `actions/api_org_sites_scan.go` (what the scan
endpoint reads and what it stores), `actions/api_org_tasks.go` (what `PATCH` accepts and when),
`actions/hub.go` (how a recurring task's child is built and what is added at dispatch), and
`actions/authz/scrub/scrub.go` (what the task API redacts).

| Failed task field | Where it goes | Note |
| --- | --- | --- |
| `params.*` (targets, excludes, nameservers, rate, max-host-rate, passes, max-attempts, max-sockets, max-group-size, max-ttl, tos, tcp-ports, tcp-excludes, screenshots, probes, every `<probe>-<option>`, scan-tags, subnet-ping and host-ping settings) | `PUT` body, same keys | The scan endpoint stores these under exactly the keys it reads them with, so a stored task parameter is already a valid scan option. |
| `params.snmp-comms`, `params.snmp-v3-*`, sensitive probe options | `PUT` body, same keys | Redacted in `/org/tasks`, read from `/export/org/tasks.json`. They are SNMP and probe options, so the scan endpoint takes them directly; the created task shows them redacted, which is taken as proof they were stored, and they are not sent a second time. |
| `params.credentials` (the scan credentials selected in the console) | `PATCH` body `params` | Tab-separated credential ids. The scan endpoint has no option for the credential selection at all, so this can only be set through `PATCH` on the held task. |
| `params.max-data-acquisition-hours`, `params.network-disruption-action` and any other stored parameter the scan endpoint does not read | `PATCH` body `params` | Applied only when the created task does not already hold the same value. |
| `name`, `description` | `scan-name`, `scan-description` | The lineage marker is appended to the description. |
| `agent_id` / `explorer_group_id` / `hosted_zone_id` | `agent` / `explorer-group-id` / `hosted-zone-id` | Exactly one is sent. For a recurring task's child this is the Explorer that actually ran it. |
| `template_id` | `scan-template` | Keeps the template link. If the template no longer exists the scan is created without it; its settings are already in the parameters. |
| `grace_period` | `scan-grace-period` | Only when non-zero; otherwise the API default applies. |
| `recur_frequency`, `start_time` | `scan-frequency: once`, `scan-start: now + 5 min`, then `start_time: now` via `PATCH` | A rerun is always a single run, created now. The recurring schedule itself is never touched. |

Parameters that describe one run rather than the scan are never copied: `task_id`, `site_id`,
`server-time`, `agent-settings`, `max-data-acquisition-end-ts`, `sample-*`, `credentialsEncrypted`,
`task-stopped`, `task-last-started-at`, `explorer-mode`, and the diagnostic flags. The hub adds
these when it hands a task to an Explorer, and once a scan is processed the cruncher writes the
Explorer's copy of the parameters back onto the task, so a failed task can carry all of them.
`max-data-acquisition-end-ts` in particular is an absolute deadline; copied forward it would abort
the rerun the moment it started.

Nothing with the value `[redacted]` is ever sent back. If the export cannot be read, the redacted
keys are dropped, the scan runs with the scanner's defaults for them, and the log names the keys.

### Why a recurring task is not simply triggered

`PATCH /org/tasks/{id}` can move a recurring task's `start_time`, and the hub would then run it
immediately, but the next occurrence is calculated from `start_time`
(`runzero/schedule/schedule.go`), so a 02:00 daily scan nudged at 08:15 becomes an 08:15 daily
scan. Creating a separate one-off task from the child's stored configuration leaves the schedule
exactly as it was.

## What counts as the same scan

- A child of a recurring task is identified by its parent. Later children of the same parent are
  later runs of the same scan.
- A rerun created by this script is identified by the lineage in its description marker, which is
  the recurring parent, or the original one-off task.
- A one-off task is its own lineage. A later task with the same name, in the same site, on the same
  Explorer, Explorer group or hosted zone is treated as a later run of it, which is what a person
  re-running it from the console produces. Same name and site on a different Explorer is treated
  as a different scan.

When one scan failed several times in the window (an hourly schedule, or yesterday's rerun failing
too), only its newest failure is evaluated and at most one rerun is created.

## Known limits

- **Scans only.** Connector and custom integration tasks that run on an Explorer are stored as
  scan tasks with a different `source_id`; they are ignored, as are sampling tasks. Their script
  source and keyword arguments are redacted and cannot be repeated from here.
- **Hidden tasks are invisible to the API.** A failed task that has been hidden is not rerun.
- **The sensitive parameters depend on the task export.** `/org/tasks` redacts them by design; the
  export currently returns the stored values. If that changes, the script keeps working but the
  reruns use scanner defaults for the credential selection and SNMP settings, and say so in the
  log.
- **An offline Explorer blocks the rerun.** The scan endpoint refuses an Explorer that is not
  connected. With `fallback_any_explorer` off the run ends in error naming the task, and tries
  again next time while the failure is inside the window. If the Explorer is still offline a day
  later, the original failure has aged out of the window and the rerun is not attempted again;
  the scheduled scan's next run is the next chance.
- **The task list is capped at 1000 rows per search.** The failure searches are narrowed by type,
  status and time, so this only matters for an organization with more than a thousand failed
  scans in a day.
- **No state between runs.** Everything the script needs to know is derived from the task list and
  the markers it writes into task descriptions. Do not remove the marker from a rerun's
  description.

## Running it from the command line

```bash
runzero script --filename runzero-rerun-failed-scans/runzero-rerun-failed-scans.star \
  --kwargs url=https://console.runzero.com \
  --kwargs org_api_token=OT... \
  --kwargs dry_run=true
```

`runzero script --filename runzero-rerun-failed-scans/runzero-rerun-failed-scans.star --validate`
checks the CONFIG block and the HTTP wiring against a local placeholder server.

## Validation

Fixture scenarios live in `tests/fixtures/`. They need no runZero credentials and make no calls to
a real console: each one stands up a local HTTP server that replays runZero API responses and runs
the real CLI against it, reusing the fixture harness from a sibling
[runzero-custom-integrations](https://github.com/runZeroInc/runzero-custom-integrations) checkout
without copying it. Run from the root of `Jamie-runZero-Scripts`:

```bash
RUNZERO_SCANNER=/path/to/rumble-scanner python3 runzero-rerun-failed-scans/tests/run.py        # every scenario
RUNZERO_SCANNER=/path/to/rumble-scanner python3 runzero-rerun-failed-scans/tests/run.py happy  # one scenario
```

Set `RUNZERO_CUSTOM_INTEGRATIONS` to the harness repository's root when it is not a sibling
directory.

| Scenario | What it pins |
| --- | --- |
| `happy` | The full create-then-patch flow for one failed recurring child: the exact searches, the export lookup, a `PUT` carrying the Explorer, name, parameters, recovered `snmp-comms` and marker but no dispatch-time keys or `[redacted]` literal, and a `PATCH` carrying only the credentials, `max-data-acquisition-hours` and `start_time`. |
| `skips` | Every reason not to rerun, with no write at all: completed since, running since, canceled by a person, superseded by a newer failure, rerun limit reached, same-name same-site task on a different Explorer not counting. |
| `newest-only` | Two failures of one scan produce one rerun, built from the newer. |
| `rerun-lineage` | A failed rerun whose recurring parent has since run successfully is left alone; the parent is found through the rerun's lineage marker. |
| `rerun-of-rerun` | A failed rerun is rerun again with `attempt=2`, the old marker replaced rather than stacked. |
| `explorer-offline` | `invalid agent` from the scan endpoint ends the run in error with the API's words, no fallback. |
| `explorer-offline-fallback` | With `fallback_any_explorer`, a second `PUT` without an Explorer. |
| `template-gone` | `scan template not found` leads to a second `PUT` without the template link. |
| `patch-fails` | A `PATCH` that keeps failing is retried, then the held task is stopped and the run ends in error. |
| `dry-run` | Reads only. |
| `list-fails` | A 401 on the task list ends the run in error. |
| `export-redacted` | An unreadable export drops the redacted keys, names them, and still reruns. |

## Asset identity

**This integration reports no assets, so it has no asset identity.** `main` never constructs an
`ImportAsset`, never calls `report_asset`, and returns `None`. The scans it creates discover assets
the way any scan does, and runZero's own ingestion decides their identity under the site the
failed scan belonged to. Nothing here constructs, rewrites, or namespaces an identity.

## Troubleshooting

- **"could not read the task list: status 401"**: the token is not valid for this console, or is
  an export token. Use an organization token.
- **"could not create the scan: status 400: invalid parameters; invalid agent"**: the failed scan's
  Explorer is not connected. Bring it back, or set `fallback_any_explorer`.
- **"could not create the scan: status 400: invalid parameters; no available agents"**: the
  Explorer was dropped (fallback) and the site has no connected Explorer at all.
- **"redacted by the API and could not be recovered"**: the export could not be read. Check that the
  token can reach `/api/v1.0/export/org/tasks.json`; the line before it carries the status.
- **"created task ... but could not apply its parameters ... the task was removed"**: the `PATCH`
  failed after retries. The held task was stopped so nothing ran half-configured; the failure is
  retried on the next run while it is in the window.
- **A scan was rerun that should not have been**: check the task's description for the marker and
  compare the lineage with the scan you expected. For one-off scans the same-scan test is name,
  site and Explorer; a rename or a different Explorer makes it a different scan.

## License

MIT
