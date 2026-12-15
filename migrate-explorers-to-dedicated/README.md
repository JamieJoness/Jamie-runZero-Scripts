# Reconnect US SaaS Explorers to a dedicated runZero tenant

Use [migrate_explorers_to_dedicated.py](./migrate_explorers_to_dedicated.py) after a
**database migration** if an Explorer is online on `console.runzero.com` but its
copied record is offline on your dedicated console.

The script requests a reinstall from your dedicated console for each approved
Explorer. It does **not** recreate organisations, move inventory, delete Explorer
records or create, edit, pause or enable scan tasks. The existing recurring scans
stay attached to the copied Explorer record. Active schedules may resume as soon
as it reconnects, so use a suitable change window.

## 1. Check the prerequisites

- Confirm both consoles still have the same organisation IDs, Explorer records,
  enrolment details and recurring scans. Matching names alone are not enough.
  If you recreated organisations with new IDs, this tool is not suitable.
- Use Python 3.9 or later on a trusted machine with HTTPS access to both consoles.
  No extra packages are needed. Each Explorer host must also be able to download
  its update from the dedicated console and connect to it.
- Use separate account API keys (`CT` prefix) for the two consoles. On each,
  open **Account settings > Account API keys > Generate API key**. You need
  read access to the relevant organisations, Explorers and tasks on both sides
  and permission to reassign Explorers on US SaaS. The script only reads the
  dedicated console. Consolidated migrations also need access to the dedicated
  account's organisation list.
- Confirm your US console supports the Explorer reassignment operation. The
  platform has a `POST /org/explorers/{id}/reassign` route that is not listed
  in the public OpenAPI specification. If it is unavailable, contact runZero
  Support rather than trying the ordinary Explorer update or uninstall actions.

## 2. Choose the destination branch and prepare your CSV

If several US accounts were consolidated into one dedicated tenant, run this
tool **once per source account**, with its own US key, export and destination
parent. For example:

| US account | Original organisation | Dedicated account | Destination path |
| --- | --- | --- | --- |
| West | `1012` | Enterprise | `Division West > 1012` |
| East | `1012` | Enterprise | `Division East > 1012` |

For the first row, use `--target-parent "Division West"`. Enter the **exact
top-level organisation name** shown in the dedicated console, not the tenant
name or the CSV's `console` label. Spaces and underscores are different.
The script checks for one direct child with the original organisation name
under that parent. It never selects a same-named child elsewhere.

The child must retain the US organisation UUID and enrolment token. Reassignment
changes the console hostname, **not** the organisation ID. A new UUID, missing
child or ambiguous match blocks the move. If the hierarchy did not change,
omit `--target-parent` from the commands below.

Save the US export as `returning-explorers.csv` in your home directory. Keep the
full file if you want to move every eligible Explorer marked `online`. Otherwise
keep only the rows you approve. The original export header works as-is:

```csv
console,organization,site,explorer_name,status,last_checkin,os,arch,version,internal_ip,external_ip,created_at,explorer_id,organization_id,site_id
```

Use the original `explorer_id` and `organization_id` UUIDs. A `status` column is
required with `--target-parent`. For an unchanged hierarchy, a file containing
only the two ID columns is treated as an explicit allowlist.
If supplied, `organization`, `explorer_name` and `site_id` must match the live
records. CSV and tab-separated UTF-8 files are supported, including Excel's
UTF-8 BOM. Duplicate IDs and mixed console labels are rejected.

When `status` is present, the script selects **only `online` rows** and skips
`offline` rows, including ones that have come online since export. Other status
values are rejected. It still checks live connectivity before moving anything.
Keep the same CSV for your pilot, batch and verification. Use a fresh export
for a later group of returning Explorers.

## 3. Configure your terminal

From the repository root, run the following in Bash or Zsh. Replace the example
URL with the exact HTTPS URL of your dedicated tenant and `Division West` in
the commands below with the parent for this export. The source is fixed to US
SaaS. If you previously set `RZ_SOURCE_URL`, it must also point to US SaaS.

```sh
cd migrate-explorers-to-dedicated
python3 --version
export RZ_TARGET_URL=https://example-tenant.runzero.com
```

Run each prompt line separately. Paste your keys when prompted, not into the
script or the CSV. The prompts hide your input.

```sh
printf 'US account key: '; read -rs RZ_SOURCE_ACCOUNT_TOKEN; printf '\n'
printf 'Dedicated account key: '; read -rs RZ_TARGET_ACCOUNT_TOKEN; printf '\n'
export RZ_SOURCE_ACCOUNT_TOKEN RZ_TARGET_ACCOUNT_TOKEN
```

## 4. Preview without making changes

```sh
python3 migrate_explorers_to_dedicated.py --csv "$HOME/returning-explorers.csv" --target-parent "Division West" --save-report
```

Preview is the default (`--dry-run`). Check the online and skipped counts,
destination hostname, parent ID, child paths, selected Explorer IDs and
number of matching scans before continuing.

| Result | Meaning |
| --- | --- |
| `READY` | Online and idle on US SaaS, offline on the dedicated console, with matching records and schedules. |
| `VERIFIED` | Online and initialised on the dedicated console, offline on US SaaS, with matching schedules. No request is needed. |
| `BLOCKED` | A check failed. Review the reason and resolve it before trying this Explorer again. |
| `PENDING` | A previous request is recorded but the move is not yet verified. The script will not send another. |
| `UNVERIFIED` | A request failed or the move could not be verified. Check both consoles before continuing. |

For each organisation the script checks the ID, name and enrolment token in
memory. It also checks Explorer ID, unique host identity, site, name, operating
system and architecture. It compares the directly assigned recurring scans by
task ID, status, frequency, start time, grace period, site, template ID and
API-visible options. Run history and calculated next-run times are not compared.
It cannot compare redacted secrets or verify the contents of linked templates.

Missing or different schedules, no directly assigned recurring scans, an
ambiguous host identity, or a task listing at the 1,000-record API limit block
the move. Group assignments and integration schedules are not migrated.

## 5. Pilot one Explorer

Replace `EXPLORER_UUID` with a `READY` Explorer ID from your CSV:

```sh
python3 migrate_explorers_to_dedicated.py --csv "$HOME/returning-explorers.csv" --target-parent "Division West" --only EXPLORER_UUID --apply
```

Type the exact confirmation phrase displayed, including the count and hostname.
The script checks the records again before submitting the request. Acceptance
means **queued**, not connected. It waits up to five minutes for the dedicated
record to come online and finish initialising, the US record to go offline, and
the schedule comparison to pass again. Use `--wait-seconds 600` for a longer wait.

Check the Explorer and its recurring tasks in the dedicated console before
proceeding. Do not create duplicate schedules.

## 6. Move the remaining Explorers and verify

Use the same CSV. The verified pilot is skipped. Only `READY` rows are included
in the confirmation count. If a move cannot be verified, the script stops before
submitting the next one. A later `--apply` also stops if any selected Explorer
has an unresolved entry in the journal.

```sh
python3 migrate_explorers_to_dedicated.py --csv "$HOME/returning-explorers.csv" --target-parent "Division West" --apply
```

Run the read-only final check:

```sh
python3 migrate_explorers_to_dedicated.py --csv "$HOME/returning-explorers.csv" --target-parent "Division West" --verify --save-report
```

Confirm every selected row is `VERIFIED`. Check the next scheduled runs in SaaS.
For the next US account, switch the source key, CSV and `--target-parent`.
Revoke any temporary migration keys when you finish.

## If a move times out or is interrupted

A timeout stops the script's wait, not the update queued on US SaaS. **Do not
resubmit the request.** Use the original CSV, parent and Explorer ID to check
just that Explorer without moving any others:

```sh
python3 migrate_explorers_to_dedicated.py --csv "$HOME/returning-explorers.csv" --target-parent "Division West" --only EXPLORER_UUID --verify --save-report
```

For `PENDING` rows, compare the request time with the US and dedicated connection
states, last check-ins and last log uploads, where available. All times are UTC.
If the Explorer is still online on US SaaS, open its details there and select
**Manage > Download logs**. The first download can be an older archive. Check the
last-saved time and download again once it advances. Convert the request time to
the log's time zone before looking for an update, download error or restart.
Do not share raw logs or update URLs; they may contain enrolment tokens.

If the logs are stale or the move remains unresolved, give runZero Support the
organisation and Explorer IDs and the UTC request time. Ask them to check the US
hub's update dispatch and the Explorer's reply before resuming the batch.

Keep the same state directory and use one operator and one machine throughout.
The default is `~/.runzero/explorer-reassignment`. To change it, supply
`--state-dir PATH` on every command from the first preview onwards.

- `reassignments.sqlite3` records the request before it is sent. The script
  never automatically retries a reassignment. Do not delete or switch journals
  to bypass a pending request.
- `--apply` saves a JSON report. `--save-report` also saves previews and
  verification results. With `--target-parent`, filenames include the parent
  UUID so each branch has its own reports. A repeat run replaces the previous
  report for that host, branch and mode. Keep the CSV, journal and reports private.
- A dropped TLS connection (`SSLEOFError`) during a read gets bounded retries.
  Certificate validation stays enabled and reassignment requests are never retried.

Exit codes: `0` all rows ready or verified in preview, or all verified on apply
or verification; `1` blocked, incomplete or unconfirmed; `2` invalid input or
configuration; `130` interrupted.

To run the offline tests without contacting a console:

```sh
python3 -B tests/test_migrate_explorers_to_dedicated.py -v
```
