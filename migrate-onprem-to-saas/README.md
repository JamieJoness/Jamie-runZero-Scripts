# Migrate from self-hosted runZero to SaaS

Use [migrate_onprem_to_saas.py](./migrate_onprem_to_saas.py) to move one organisation
or your whole account to an existing runZero SaaS tenant. Run it in a terminal, not
in the Custom Integrations editor.

**The script only reads your self-hosted console.** It previews changes by default.
It writes to SaaS only when you use `--apply` and confirm the destination ID.

## What moves

| Area | What the script does | What you need to do |
| --- | --- | --- |
| Organisations and sites | Creates missing sites, including scope, exclusions, subnets and subnet tags. Whole-account mode also creates the active, non-demo organisation hierarchy and copies supported retention settings. | Check existing settings and configure site-level retention. |
| Inventory | Imports available, processed scans, samples, imports and connector results, oldest first. | Compare the rebuilt inventory with your source. This is not a database restore. IDs, event history and asset counts may differ. |
| Asset details | Copies tags, comments and criticality for unambiguous IP/MAC matches within a mapped site. Whole-account mode also maps supported ownership types and assignments. | Review unmatched assets and conflicting values. Existing SaaS annotations take precedence. |
| Templates and integrations | Whole-account mode creates scan templates with mapped permissions and custom integration definitions. | Check template options, restore Starlark scripts, recreate credentials and configure integration syncs. |
| Users and access | Whole-account mode reports differences in users, groups and roles. It does not grant access or send invitations. | Configure users, groups, roles, SSO and new API keys in SaaS. |
| Explorers and schedules | Lists recurring tasks for review. A separate optional step can stage eligible scan schedules. | Re-enrol Explorers, recreate unsupported schedules and verify assignments before enabling them. |
| Other console settings | Does not copy saved queries, dashboards or goals. | Recreate the ones you need. |

## 1. Prepare your environment

- Confirm your SaaS tenant is licensed, in the correct region and approved to receive your data.
  Start with an empty destination where possible. Imports made by other tools may be duplicated.
- Use a trusted machine that can reach both consoles and the source archive download URLs over
  HTTPS. You do not need to expose your self-hosted console to the internet.
- Install Python 3.9 or later. No additional packages are required. Allow temporary disk space
  for the largest archive and its prepared copy.

The examples use Bash or Zsh. From the repository root, run:

```sh
cd migrate-onprem-to-saas
python3 --version
python3 migrate_onprem_to_saas.py --help
```

If you downloaded just the script, open a terminal in the directory containing it instead.
Use the same terminal for the remaining steps.

## 2. Set the console addresses

Replace the example source address with your console URL. For the destination, use
`https://console.runzero.com` for US or `https://console-eu.runzero.com` for EU.

```sh
export RZ_SOURCE_URL=https://runzero.example.com
export RZ_TARGET_URL=https://console.runzero.com
```

Both addresses accept an optional `/api/v1.0` suffix. If your source uses a private CA,
set `RZ_SOURCE_CA_BUNDLE` to the path of its trusted PEM file. If your archive downloads
use a separate storage host, set `RZ_SOURCE_STORAGE_HOST` to its exact `host[:port]`,
without a scheme, path or signed query string. TLS verification stays enabled.

## 3. Choose one migration scope

Create a separate API key on each console. Your source key needs read and export access.
Your SaaS key needs read access and permission to create and update the selected objects.
Export-only keys cannot perform the migration.

Choose **one** option below in the same terminal you used for step 2. Do not mix account
and organisation keys. Run each prompt line separately. Your keys stay hidden as you
type and do not need to go in the script.

### A. Whole account

On each console, go to **Account > Account settings > Account API keys** and select
**Generate API key**. Use the keys starting with `CT`. Leave both organisation IDs unset.

```sh
printf 'Self-hosted account key: '; read -rs RZ_SOURCE_ACCOUNT_TOKEN; printf '\n'
printf 'SaaS account key: '; read -rs RZ_TARGET_ACCOUNT_TOKEN; printf '\n'
export RZ_SOURCE_ACCOUNT_TOKEN RZ_TARGET_ACCOUNT_TOKEN
```

Use `--all-orgs` on every run. The script matches organisations by name and checks
their parent relationships. It does not turn a restricted template into a global one.

### B. One existing organisation on each console

On each console, open **Organizations**, select the organisation, then choose
**Edit organization** and generate an **Organization API** key starting with `OT`.

```sh
printf 'Self-hosted organisation key: '; read -rs RZ_SOURCE_ORG_TOKEN; printf '\n'
printf 'SaaS organisation key: '; read -rs RZ_TARGET_ORG_TOKEN; printf '\n'
export RZ_SOURCE_ORG_TOKEN RZ_TARGET_ORG_TOKEN
```

**Alternative with account keys:** use the `CT` key prompts from option A instead of
the `OT` prompts. Copy the **ID** from each organisation's details page and set both:

```sh
export RZ_SOURCE_ORG_ID='replace-with-self-hosted-organisation-uuid'
export RZ_TARGET_ORG_ID='replace-with-saas-organisation-uuid'
```

For either single-organisation option, **omit `--all-orgs` from every command below**.
Create any required custom integration definitions in SaaS with the same names as
the originals before importing their data.

## 4. Preview and check downloads

```sh
python3 migrate_onprem_to_saas.py --all-orgs --save-report
```

Check the printed source, destination, IDs and state directory. Open `copy-preview.json`
in that directory. Review `mappings`, `access`, `schedules`, `manual` and `errors`.
Asset matches reflect the current SaaS inventory, not the results of a future import.

The normal preview does not download archives. To validate one pending archive per
organisation without uploading it, run:

```sh
python3 migrate_onprem_to_saas.py --all-orgs --check-downloads --max-imports 1
```

The script leaves existing organisation settings and site definitions alone by default.
If you want to update them, include `--update-existing` in both your preview and your
copy command. Review this carefully: it can change retention, site scope and exclusions.

## 5. Copy and verify

Once you have reviewed the preview, run the copy. For a whole account:

```sh
python3 migrate_onprem_to_saas.py --all-orgs --apply
```

For a single organisation:

```sh
python3 migrate_onprem_to_saas.py --apply
```

Verify the destination again and type the **target account ID** or **target organisation ID**
shown in the preview. For unattended confirmation, `--confirm-target UUID` with `--apply`
must match that exact ID.

The script waits for SaaS to process the uploads before applying asset details, then checks
those changes against a fresh export. Review `copy.json` and compare the inventory by
organisation and site. Resolve errors before cutting over.

For a smaller first run, add `--max-imports 1` to the copy command. This limits new uploads
per organisation, **not configuration changes**. Run again without the limit to finish the
history. Asset details are deferred while that organisation has unfinished imports.

## 6. Finish setup and cut over

1. Use the report to reconcile access and complete the manual setup listed above.
2. Re-enrol your Explorers in SaaS. Check connectivity, site assignments and credentials.
3. Recreate integration syncs and review recurring scans. Keep the source schedules and
   their SaaS replacements from running at the same time.
4. Once the last source tasks have finished processing, repeat the copy command to pick up
   any remaining results. Verify the SaaS inventory and confirm new data is arriving.
5. Keep your source available until you have verified the migration. Revoke temporary
   migration keys when you no longer need them.

### Optional: stage recurring scan schedules

You can recreate schedules manually instead. To preview which ones are eligible, run:

```sh
python3 migrate_onprem_to_saas.py --all-orgs --stage-schedules --save-report
```

Review `schedules-preview.json`. Staging needs a mapped site, a unique same-name connected
Explorer eligible for that site, any linked template mapped, and a start or next run at
least one hour away. Credential-bound, continuous, Explorer group, hosted zone and
integration schedules require manual review.

**Attend this step.** The API creates a future schedule as active. The script immediately
requests a pause and checks the response, but these are separate operations. If interrupted
or if a pause fails, **check Tasks in SaaS immediately**. Do not assume the task is paused.

```sh
python3 migrate_onprem_to_saas.py --all-orgs --stage-schedules --apply
```

Check `schedules.json` and verify each schedule's status, scope, timing, credentials and
Explorer in SaaS before enabling it. This pass does not reimport task data.

## Resume or troubleshoot

Keep the same machine, scope and state directory for every pass. The default is
`~/.runzero/migration-<id>`. To choose a different location, use `--state-dir PATH`
from the first run onwards. Protect this directory: it contains `migration.sqlite3`
and reports with inventory and access details. Each run replaces its corresponding
report. Do not delete the journal or run two copies at once.

| Situation | What to do |
| --- | --- |
| Interrupted copy or timed-out import | Check SaaS Tasks, then repeat the same copy command. Use `--wait-seconds N` to change the polling timeout per import (default 1,800 seconds). |
| Unconfirmed submission | Check SaaS first. **Only if no task was created**, add `--retry-unconfirmed SOURCE_TASK_UUID` to the relevant `--apply` command. |
| Unavailable archive | A failure holds later imports for that site. To intentionally omit a never-submitted archive, add `--exclude-task SOURCE_TASK_UUID` to the copy command. Repeat the option for multiple IDs. The journal remembers exclusions on apply. |
| Missing asset details | Once imports have processed, preview with `--metadata-only`, then add `--apply`. Check `metadata.json`. This pass does not upload archives. |
| Unresolved pause | Check the task in SaaS immediately, then repeat the scheduling pass with `--apply` to recover pending pauses. |

`--dry-run` explicitly selects the default preview. `--save-report` saves a preview locally;
apply runs save reports automatically. Exit codes: `0` no automatic errors (still check
manual items and deferred uploads), `1` migration or verification failure, `2` configuration
or argument error, `130` interrupted.

To run the included tests without connecting to either console:

```sh
python3 -B tests/test_migrate_onprem_to_saas.py -v
```
