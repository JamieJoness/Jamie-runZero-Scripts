<div align="center">

# Jamie's runZero Scripts

**Custom integrations, migration tools and reporting scripts for the [runZero](https://www.runzero.com) platform.**

![Starlark](https://img.shields.io/badge/Starlark-custom%20integrations-4B32C3?style=flat-square)
![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![runZero](https://img.shields.io/badge/runZero-SaaS%20%7C%20self--hosted-00B2A9?style=flat-square)
![Scripts](https://img.shields.io/badge/scripts-40%2B-informational?style=flat-square)

[Custom integrations](#custom-integrations) ·
[runZero automation](#runzero-automation) ·
[Migration tools](#migration-and-consolidation-tools) ·
[Reports and exports](#reports-and-exports) ·
[Getting started](#getting-started) ·
[Testing](#testing)

</div>

---

Each script here started as a real request from a runZero customer: a data source with no built-in integration, a tenant to move, a report the console does not produce, or a scheduled job nobody wants to run by hand. They are collected here so the next person with the same problem can start from working code.

The repository holds two kinds of tool:

| Kind | Language | Where it runs |
|---|---|---|
| **Custom integrations** | Starlark (`.star`) | Inside runZero, on an Explorer or hosted zone, as a scheduled custom integration task |
| **Command-line tools** | Python (`.py`) | In a terminal on your own machine, against the runZero API |

> [!IMPORTANT]
> These are field-built scripts, not officially supported runZero products. Many were built from vendor API documentation and tested with synthetic responses, not against a live system. Each folder's README states what has and has not been tested. Read it, run a preview or small pilot first, and check the results before you schedule anything across an estate.

## Custom integrations

Custom integrations pull assets and attributes from a third-party system into runZero inventory, where they merge with scan and integration data. Folders with a README have full set-up instructions; single files carry their configuration notes in the script header.

### Endpoint, EDR and security tools

| Integration | What it imports | Tests |
|---|---|:---:|
| [Elastic Defend](./elastic-defend/) | Protected endpoints from Kibana, with agent, policy, isolation and OS detail | ✅ |
| [Microsoft Defender AV Health](./microsoft-defender-av-health/) | Microsoft's per-device verdicts on whether the Defender platform, engine and signatures are up to date | ✅ |
| [Sophos EDR](./sophos-edr/) | Computer and server endpoints from Sophos Central | |
| [Trellix Rogue System Detection](./trellix-rsd/) | Every interface RSD sensors have seen, including devices with no Trellix Agent | |
| [Trellix Protect Plus EDR (SaaS)](./trellix_protect_plus_edr_saas_custom_integration.star) | Managed endpoints from the Trellix ePO Cloud devices API | |
| [ThreatLocker](./threatlocker_custom_integration.star) | Devices from the ThreatLocker Portal API | |
| [ThreatLocker (debug variant)](./custom-integration-threatlocker.starlark) | As above, with verbose logging and an EU portal default | |
| [Netskope](./Netskope%20Custom%20Integration.star) | Devices reporting to a Netskope tenant | |
| [Cloudflare](./cloudflare_custom_integration.star) | Cloudflare Zero Trust (WARP) devices | |

### Device management and IT inventory

| Integration | What it imports | Tests |
|---|---|:---:|
| [Lansweeper on-premises (SQL)](./lansweeper-onprem/) | Assets, hardware and software from the Lansweeper Classic SQL database | |
| [MECM inventory](./mecm-inventory/) | Hardware, software and update inventory the native MECM integration does not import | |
| [ManageEngine Endpoint Central](./manage-engine-endpoint-central/) | Managed computers from an on-premises server, with every network adapter | |
| [ManageEngine Endpoint Central (single file)](./manage_engine_endpoint_custom_integration.star) | Earlier, simpler version of the above | |
| [NinjaOne tag filter](./ninjaone-tags/) | NinjaOne devices selected by device tag, with extended inventory | |
| [Offline software inventory](./software-inventory/) | Converts `software.exe` output into a runZero scan archive for air-gapped sites | |

### Network, virtualisation and vulnerability data

| Integration | What it imports | Tests |
|---|---|:---:|
| [Nutanix Prism Central (v4 API)](./nutanix-prism-central-v4/) | Guest VMs and hypervisor hosts for every cluster Prism Central manages | ✅ |
| [SR OS VPRN ARP](./sros-vprn-arp/) | IP-to-MAC pairs from every VPRN on Nokia SR OS routers, over SNMPv3 | ✅ |
| [Aruba AirWave](./aruba-airwave/) | Managed devices, APs, radios, SSIDs and wireless clients | |
| [Tenable Nessus Manager](./tenable-nessus-manager/) | Hosts running a linked Nessus Agent, with group and status detail | ✅ |
| [Detectify](./detectify/) | External attack surface: IPs, domains, open ports, technologies and vulnerabilities | |
| [Nuclei scan results](./standalone-nuclei-import/) | Findings from a Nuclei scan you run yourself, as vulnerabilities | |

## runZero automation

These integrations work on runZero itself, through the runZero API, rather than importing from another vendor. Schedule them like any other custom integration.

| Script | What it does | Tests |
|---|---|:---:|
| [Rerun failed scans](./runzero-rerun-failed-scans/) | Reruns any scan that failed in the last day, unless it has already succeeded since | ✅ |
| [Task sync](./runzero-task-sync/) | Mirrors completed tasks from one runZero console into another | |
| [HaloITSM certificate digest](./haloitsm-certificate-digest/) | Opens one weekly HaloITSM ticket listing certificates that expire within 14 days | |
| [Vulnerability remediation tagger](./vuln_remediation_auto_tag.star) | Writes a `remediation_priority` tag (P1 to P5) from an asset's `vuln_tier` tag and its vulnerabilities | |
| [Asset auto-delete](./asset_auto_delete.star) | Deletes every asset matching a query, on a schedule | |

## Migration and consolidation tools

Python tools for moving or reshaping runZero accounts. All of them read the source without changing it, and the newer ones preview by default and write only when you pass `--apply`.

| Tool | What it does | Tests |
|---|---|:---:|
| [Self-hosted to SaaS](./migrate-onprem-to-saas/) | Moves one organisation, or a whole account, from a self-hosted console to SaaS | ✅ |
| [SaaS to self-hosted task sync](./saas-to-selfhosted-sync/) | Copies scan and integration task data from SaaS into a self-hosted console | ✅ |
| [Explorers to a dedicated tenant](./migrate-explorers-to-dedicated/) | Reconnects US SaaS Explorers to a dedicated tenant after a database migration | ✅ |
| [`migrate_tenants.py`](./migrate_tenants.py) | Recreates a tenant on another console, for example US to EU | |
| [`runzero_collapse_orgs.py`](./runzero_collapse_orgs.py) | Collapses many organisations on one console into a single flat organisation | |
| [`runzero_consolidate_user_permissions.py`](./runzero_consolidate_user_permissions.py) | After a console merge, scopes each migrated user to their old console's organisation | |

## Reports and exports

| Tool | What it produces |
|---|---|
| [`asset_type_vuln_report.py`](./asset_type_vuln_report.py) | Excel workbook of medium, high and critical vulnerabilities, one tab per asset type |
| [`runzero_asset_loss_triage.py`](./runzero_asset_loss_triage.py) | Report and raw data explaining why an organisation's asset count dropped, ready for runZero support |
| [Meraki VLAN report](./runzero-meraki-vlan/) | Which Meraki-sourced assets have a VLAN, which do not, and the most common VLANs |
| [`runzero_export_explorers.py`](./runzero_export_explorers.py) | CSV of every Explorer per console, with organisation, site and online status |
| [`runzero_export_console_users.py`](./runzero_export_console_users.py) | CSV of the people who log in to each console |
| [`runzero_api_client_orgs.py`](./runzero_api_client_orgs.py) | The organisations an API client can reach, and optionally their inventory |
| [`runzero_export_to_tenable.py`](./runzero_export_to_tenable.py) | Pushes every runZero asset IP into Tenable Security Center as a static asset list |
| [`runzero_asset_deletion_script.py`](./runzero_asset_deletion_script.py) | Deletes assets matching an inventory query, with a CSV record of what was removed |

## Getting started

### Run a custom integration

1. Open the folder or file for the integration and read its README or header, which lists the vendor credentials, roles and network access you need. You only need the `.star` file itself: copy its contents from GitHub.
2. In runZero, open the [Custom sources page](https://console.runzero.com/custom-integrations) (Superuser access is required), click **Add custom integration** and paste in the `.star` script.
3. Add a credential on the [Credentials page](https://console.runzero.com/credentials). The README or script header says which credential fields hold the URL, key and secret.
4. Create a task that runs the integration on an Explorer (for on-premises systems) or a hosted zone (for SaaS APIs), then check the task log and the imported assets.

runZero's own guide covers the editor, the Starlark libraries and scheduling: [Custom integration scripts](https://help.runzero.com/docs/custom-integration-scripts/).

### Run a Python tool

Every tool is a single, self-contained file, so you only need the one you want. Open it on GitHub, click **Download raw file** (or **Raw**, then save the page), or fetch it from the command line:

```bash
curl -O https://raw.githubusercontent.com/JamieJoness/Jamie-runZero-Scripts/main/migrate-onprem-to-saas/migrate_onprem_to_saas.py
```

```bash
python3 migrate_onprem_to_saas.py --help
```

Most tools need Python 3.8 or later and a runZero API token (an organisation, account or export token, depending on the tool). Many use only the Python standard library. A few also need `requests`, and the vulnerability report needs `openpyxl` too:

```bash
python3 -m pip install requests openpyxl
```

Scripts take their settings from command-line options, environment variables or variables at the top of the file, as their README or header explains. If you edit a token into a file, do not share that copy.

## Testing

Folders marked ✅ above include automated tests. For the custom integrations, these replay sample API responses through the runZero integration engine and check the assets that come out. They cover paging, failed logins, empty results, a request failing part way through, bad or duplicate records, rate limiting, and whether an asset keeps the same ID after it is renamed or moved. The sample responses are built from the vendor's API documentation, not captured from a live system, so they show the logic works but cannot prove it against your environment.

Before you rely on an integration, try it on your own data first:

1. Create a test organisation in runZero, or run the first task against a small scope.
2. Run the task once by hand and read the task log for warnings or errors.
3. Check a few imported assets against the source system: names, IP and MAC addresses, and any custom attributes.
4. Run it a second time and confirm it updates the same assets rather than creating duplicates.
5. Schedule it once the results look right.

To rerun an integration's fixture tests yourself, download the [runZero CLI](https://help.runzero.com/docs/custom-integration-scripts/#cli) from your runZero console and check out the public [runzero-custom-integrations](https://github.com/runZeroInc/runzero-custom-integrations) repository next to this one, because the tests reuse its harness. Then point `RUNZERO_SCANNER` at the CLI:

```bash
RUNZERO_SCANNER=/path/to/runzero python3 nutanix-prism-central-v4/tests/run.py
```

The Python tools that have tests use the standard library's `unittest`. Download the tool's `tests/` folder alongside the script and run:

```bash
python3 -m unittest discover -s tests
```

## Repository layout

```text
Jamie-runZero-Scripts/
├── <integration-name>/        # one folder per newer integration or tool
│   ├── README.md              # set-up, permissions, fields and test status
│   ├── <integration-name>.star
│   └── tests/                 # automated tests, where present
├── *.star / *.starlark        # earlier single-file integrations
└── *.py                       # single-file command-line tools
```

## Related resources

- [runZero documentation](https://help.runzero.com/docs/)
- [Custom integration scripts](https://help.runzero.com/docs/custom-integration-scripts/)
- [runZero custom integrations library](https://github.com/runZeroInc/runzero-custom-integrations), the official community collection
- [runZero API reference](https://help.runzero.com/docs/leveraging-the-api/)
