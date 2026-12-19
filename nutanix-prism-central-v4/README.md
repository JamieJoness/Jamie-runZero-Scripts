# Custom Integration: Nutanix Prism Central (v4 API)

Imports guest VMs and hypervisor hosts from **Nutanix Prism Central** through
the **v4 REST API**, for every cluster that Prism Central manages, in one task.

It replaces the Nutanix Prism integration from the runZero custom integrations
library (`nutanix-prism`), which reads the Prism Element **v2.0** API. Nutanix
has deprecated the v2.0 API in favour of v4. Two other differences matter in
practice:

- **One integration per Prism Central, not one per cluster.** The v2.0
  integration talks to a single Prism Element cluster. This one asks Prism
  Central, which lists the VMs and hosts of every cluster it manages.
- **The asset ids are the same.** Ids keep the v2.0 integration's scheme,
  `nutanix:<cluster-uuid>:<kind>:<uuid>`. If you swap the script inside an
  existing custom integration, the assets it already created keep their ids
  and are updated rather than duplicated. See [Asset identity](#asset-identity)
  for the one assumption behind this.

## How it works

1. **Clusters.** `GET /api/clustermgmt/v4.0/config/clusters` gives every
   cluster's name, AOS version and hypervisor type. Prism Central lists itself
   in this result (`config.clusterFunction` contains `PRISM_CENTRAL`); that
   entry is used for nothing else. This call also proves the credential: a
   `401` or `403` here ends the task in error before anything else is read.
2. **Categories.** `GET /api/prism/v4.0/config/categories` maps each category
   `extId` to its `key` and `value`, so VM category references can become
   `key=value` tags.
3. **Hosts.** `GET /api/clustermgmt/v4.0/config/hosts` lists the hosts of
   every managed cluster. For each host,
   `GET /api/clustermgmt/v4.0/config/clusters/{clusterExtId}/hosts/{hostExtId}/host-nics`
   returns its physical NICs, which gives host assets their MAC addresses (the
   v2.0 integration had none).
4. **AHV VMs.** `GET /api/vmm/v4.0/ahv/config/vms`, streamed page by page.
5. **ESXi VMs.** `GET /api/vmm/v4.0/esxi/config/vms`, for clusters running
   ESXi. Optional: a failure here is logged and does not fail the task.

Every list call pages with `$page` (0-based) and `$limit` (1 to 100) and stops
when it has read `metadata.totalAvailableResults` rows, or on a short or empty
page. All calls are `GET` with HTTP Basic authentication.

## runZero requirements

- Superuser access to the [Custom Integrations configuration](https://console.runzero.com/custom-integrations) in runZero.
- An Explorer that can reach Prism Central on TCP/9440.

## Nutanix requirements

- **Prism Central pc.2024.3 or later.** That is the release where the v4.0
  APIs this script uses became generally available. The managed clusters must
  run AOS 6.7 or later (6.8 or later for the AHV VM list).
- A Prism Central user with the built-in **Prism Viewer** role. It is the one
  built-in read-only role that Nutanix lists for every endpoint above. Virtual
  Machine Viewer is **not** enough: it cannot list hosts.
- The Prism Central URL with its port, for example
  `https://prism-central.example.com:9440`.

### Creating the service account

1. Sign in to Prism Central as an administrator.
2. Go to **Admin Center** > **IAM** > **Users** (or **Local User Management**
   on older releases) and create a local user, or use a directory account.
3. Go to **Authorization Policies** (or **Roles**) and assign the user the
   **Prism Viewer** role with **full access** to all entities, so it can see
   every cluster.

## Steps

### runZero configuration

1. [Create the Custom Integration](https://console.runzero.com/custom-integrations/new).
   - Add a Name and Icon for the integration (e.g., "Nutanix Prism Central").
   - Toggle `Enable custom integration script` and paste in `nutanix-prism-central-v4.star`.
   - Click `Validate`, then `Save`.
   - **Replacing the v2.0 integration:** to keep existing asset ids, paste this
     script over the old one in the **existing** custom integration rather than
     creating a new one, then update its credential with the Prism Central URL
     and user. A new custom integration is a new source, so its assets would
     not match the old source's ids and the old ones would go stale.
2. [Create the Credential for the Custom Integration](https://console.runzero.com/credentials).
   - Select the type `Custom Integration Script Secrets`.
   - Fill in the parameters below.
3. [Create the Custom Integration task](https://console.runzero.com/ingest/custom/).
   - Select the Credential and the Custom Integration created above.
   - Select the Explorer that can reach Prism Central.
   - Set the schedule. Daily is usually enough for VM inventory.

### Parameters

| Key | Required | Default | Description |
| --- | --- | --- | --- |
| `url` | yes | | Prism Central base URL with port, e.g. `https://prism-central.example.com:9440`. Any path is ignored. |
| `username` | yes | | Prism Central user with the Prism Viewer role. |
| `password` | yes | | Password for that user (secret). |
| `import_vms` | no | `true` | Import AHV guest VMs. |
| `import_esxi_vms` | no | `true` | Import guest VMs on ESXi-backed clusters. Failure is logged, not fatal. |
| `import_hosts` | no | `true` | Import the hypervisor hosts. |
| `import_host_nics` | no | `true` | Read each host's NICs for MAC addresses. One extra paged call per host. |
| `import_cvms` | no | `false` | Also import each node's Controller VM as its own asset. Off by default because the v2.0 integration never created these. |
| `categories_as_tags` | no | `true` | Add VM categories as `key=value` tags. |
| `page_size` | no | `100` | `$limit` on every list call, 1 to 100. |
| `tls_disable_validation` | no | `false` | Skip TLS certificate verification. Prism Central ships with a self-signed certificate, so this is often needed unless you supply `tls_ca_cert`. |
| `tls_ca_cert` | no | | PEM CA certificate to trust instead of disabling validation. |

The `tls_*` and `http_*` keys come from the shared `OPTIONS_TLS` and
`OPTIONS_HTTP` option sets, so the credential form also offers client
certificates, certificate pinning (`tls_peer_hash`) and a custom User-Agent.

### What's next?

- Search for everything this integration touched with
  `custom_integration:nutanix-prism-central-v4` or `tag:nutanix`.
- Hosts carry the attribute category `host`, guests `vm` and Controller VMs
  `cvm`.
- Category tags read like `tag:Environment=Production`. Whitespace in a key or
  value becomes `_`, because tags cannot contain spaces.
- Every asset carries `tag:cluster=<cluster name>`, and VMs carry
  `tag:power=on`, `off` or `paused`.

## Running it from the command line

```bash
runzero script --filename nutanix-prism-central-v4/nutanix-prism-central-v4.star \
  --custom-integration-id <uuid> --output ./nutanix-pc-run --overwrite \
  --kwargs url=https://prism-central.example.com:9440 \
  --kwargs username=runzero-viewer \
  --kwargs password='<password>' \
  --kwargs tls_disable_validation=true
```

Any well-formed UUID works for `--custom-integration-id` on a local run. Set
`import_vms=false` first to check the host import on its own. The log ends with
a summary line counting the assets reported, malformed records skipped,
category references that did not resolve and hosts whose NICs could not be read.

To check the `CONFIG` block and the HTTP and TLS wiring without Prism Central:

```bash
runzero script --filename nutanix-prism-central-v4/nutanix-prism-central-v4.star --validate
```

## Asset identity

Evidence for every `extId` used below: in the v4.0 OpenAPI specifications the
Host, Cluster, AHV `Vm` and ESXi `Vm` models all extend
`common.v1.0.response.ExternalizableAbstractModel`, which documents `extId` as
"the globally unique identifier for that instance", with a UUID pattern. The
ids are namespaced by cluster as well, which uniqueness does not need, so they
match the strings the v2.0 integration built.

### Hypervisor hosts

- Target entity: one physical node running AHV, ESXi or Hyper-V.
- Source ID field: `extId` on each record of `GET /config/hosts`.
- Documentation evidence: clustermgmt v4.0 `Host` extends
  `ExternalizableAbstractModel` (globally unique UUID `extId`).
- Uniqueness scope: global. The id is also namespaced by `cluster.uuid` from
  the same record, for v2.0 continuity.
- Cardinality: one record per node.
- Stability: survives reboot, rename and address change. Treat a re-image or a
  cluster remove and re-add as a new node.
- Reuse behaviour: a UUID, so not reassigned to another node.
- Presence: a record with no `extId` or no `cluster.uuid` is skipped and
  counted.
- Final runZero ID: `nutanix:<cluster-uuid>:host:<host-extId>`
- Missing-ID behaviour: skip. No fallback id is ever built.
- Match behaviour: default (asset type `host`), with no `assetTypeBehavior` entry and no integration-wide
  `matchBehavior`, so all break flags stay on. The management address is
  static and the name is the node name AHV also reports as its hostname, so
  there is no churn to relax for. The breaks protect against merging the host
  into its own Controller VM or BMC, which share its subnet.
- Verdict: authoritative foreign ID.

### Guest VMs (AHV and ESXi)

- Target entity: one guest VM.
- Source ID field: `extId` on each record of the AHV or ESXi VM list.
- Documentation evidence: vmm v4.0 `ahv.config.Vm` and `esxi.config.Vm` extend
  `ExternalizableAbstractModel` (globally unique UUID `extId`).
- Uniqueness scope: global. The id is also namespaced by `cluster.extId` from
  the same record, for v2.0 continuity.
- Cardinality: one record per VM. Each virtual NIC becomes its own interface,
  so a multi-homed guest keeps each address on the right MAC.
- Stability: survives live migration, rename, power cycling and re-addressing.
  A clone is a new VM with a new `extId`. **The id never contains the host the
  VM runs on**, so a live migration does not create a second asset. The
  `identity-after-migration` fixture covers this. A move to **another
  cluster** changes the `cluster.extId` part of the id, so runZero sees a new
  asset (the v2.0 integration behaved the same way). Whether Nutanix keeps the
  VM's `extId` across a cross-cluster migration is not documented.
- Reuse behaviour: a UUID, so not reassigned to another VM.
- Presence: a record with no `extId` or no `cluster.extId` is skipped and
  counted.
- Final runZero ID: `nutanix:<cluster-uuid>:vm:<vm-extId>`
- Missing-ID behaviour: skip. No fallback id is ever built. A row repeated in
  the same run (offset paging over a list that changes mid-walk) is reported
  once and counted as a duplicate.
- Match behaviour: asset type `vm`, with `assetTypeBehavior` `no-ip-break no-name-break`.
  A guest's address is learned by the hypervisor and goes stale, and its name
  is the Prism label rather than the guest's own hostname, so neither should
  block a merge. `mac-break` stays on, because the virtual MAC is the one
  stable signal a guest record has. The usual setting for an authoritative
  id would also add `no-mac-break`; it is left off because a virtual MAC only
  changes when a NIC is removed and re-added, and the v2.0 integration kept
  `mac-break` on as well.
- Verdict: authoritative foreign ID.

### Controller VMs (only with `import_cvms`)

- Built from the host record's `controllerVm.externalAddress`. The v4 host
  model gives the CVM addresses but no CVM identifier, and a node runs exactly
  one CVM, so the id is keyed on the host.
- Final runZero ID: `nutanix:<cluster-uuid>:cvm:<host-extId>`
- Cardinality: one CVM per node, by Nutanix design.
- Missing-ID behaviour: no CVM asset when the host has no CVM address.
- Match behaviour: asset type `cvm`, with `assetTypeBehavior` `no-name-break`.
  The record has no hostname and no MAC; it correlates with the scanned CVM on
  its address.
- Verdict: derived from the parent host's authoritative id. It stays stable
  while the node keeps its `extId`.

### Continuity with the v2.0 integration

The v2.0 integration's ids are `nutanix:<cluster uuid>:host:<host uuid>` and
`nutanix:<cluster uuid>:vm:<vm uuid>`. This script builds the same strings from
the v4 `extId` values. That gives continuity **only if each v4 `extId` equals
the uuid v2.0 returned for the same entity**. This is how Nutanix entities are
generally keyed, but no Nutanix document found states it outright, so check it
on the first run: compare a few asset ids before and after the switch, or run
the new script into a test custom integration first.

## Notes

### What is imported

**Hosts:** hostname (`hostName`), the hypervisor management address
(`hypervisor.externalAddress`), one interface per physical NIC with its MAC
(and any address on it), `os` and `osVersion` from `hypervisor.type` and
`hypervisor.fullName`, `model` from `blockModel`, manufacturer Nutanix, device
type Hypervisor, tags `nutanix`, `hypervisor`, `cluster=<name>`,
`state=<hypervisor state>`, and `nutanix_*` attributes for the cluster, CPU,
memory, block serial, maintenance state, node status, secure boot, reboot
pending, boot time (raw and normalised) and the CVM and IPMI addresses.

**VMs:** hostname (the VM name), one interface per NIC with its MAC and
addresses, `os` from `guestTools.guestOsVersion` (AHV, only when Nutanix Guest
Tools is installed) or `guestOsName` (ESXi), device type Virtual Machine, tags
`nutanix`, `vm`, `cluster=<name>`, `power=<state>` and one `key=value` tag per
category, and `nutanix_*` attributes for the host the VM runs on, CPU and
memory sizing, machine type, BIOS UUID, create and update times, and the
category list.

### Addresses

- AHV VM NICs: the learned addresses (`networkInfo.ipv4Info.learnedIpAddresses`),
  the IPAM address (`networkInfo.ipv4Config.ipAddress`) and secondary addresses
  (`networkInfo.ipv4Config.secondaryIpAddressList`). The v4.1 NIC layout
  (`nicBackingInfo` and `nicNetworkInfo`, including learned IPv6 addresses) is
  read too, so raising the API version later needs no mapping change. The v4.0
  AHV VM model has no IPv6 field.
- ESXi VM NICs: `networkInfo.ipAddressInfo.ipv4Addresses` and `ipv6Addresses`.
- A powered-off guest, or one whose address AHV does not manage or learn, has a
  MAC and no address. It is imported with a MAC-only interface.
- Loopback, link-local and unspecified addresses are dropped everywhere.
- **Controller VM and IPMI addresses are never attached to the host.** They
  belong to separate machines (the CVM guest and the BMC) that runZero scans as
  their own assets. They are kept in `nutanix_controller_vm_address`,
  `nutanix_ipmi_address` and `nutanix_addresses_not_imported`.
- The host management address sits on its own MAC-less interface, because the
  API does not say which physical NIC carries it (on AHV it is the `br0`
  bridge).

### Failure behaviour

- A rejected credential, or a cluster list that cannot be read, ends the task
  in error before any asset is imported.
- An AHV VM or host list that fails part way ends the task in error, after the
  assets already read have been imported, so a truncated estate is never
  reported as complete.
- Categories, host NICs and the ESXi VM list are optional. A failure there is
  logged (host NIC failures are named for the first five hosts and counted
  after that) and the run carries on.
- One malformed record is skipped and counted, never fatal. Field values go
  through the runZero `coerce` helpers, so a value of an unexpected type
  becomes empty rather than stopping the import.
- Every listing is bounded by `maxPages` (1,000 pages, so 100,000 records at
  the maximum page size). A listing that needs more ends the task in error
  rather than importing a truncated set.

### Rate limits

Prism Central applies per-endpoint limits. The VM lists are the tightest: 2
requests per second on an X-Small Prism Central, up to 7 on X-Large; the
clustermgmt lists allow 10 and categories 20. A run sends requests one at a
time, and the HTTP helper retries `429` and `5xx` responses with exponential
backoff that honours `Retry-After`, so a large estate is slower but completes.

### Differences from the v2.0 integration

- Covers every cluster Prism Central manages, not one Prism Element.
- Hosts now have MAC addresses, from the host NIC API.
- VMs now have `os` when Nutanix Guest Tools reports one. The v2.0 integration
  left `os` empty. It is not marked as trusted, so runZero's own fingerprinting
  still takes precedence.
- Categories become tags. v2.0 had no category data.
- ESXi guest VMs are read from their own v4 list.
- Tags use `key=value` (`cluster=Cluster_A`, `power=on`), where v2.0 used
  `cluster:<name>` and `power:<state>`. Saved searches on the old tags need
  updating.
- `nutanix_power_state` is lower case (`on`, `off`, `paused`) to match the v2.0
  values, but v4 also reports `undetermined`.
- Some `nutanix_*` attribute names differ, because the v4 fields differ (for
  example `nutanix_memory_size_bytes` instead of `nutanix_memory_mb`).
- Merge behaviour: the library script declares `no-ip-break no-name-break`
  integration-wide, which also relaxes hosts, although its README describes
  host breaks as left on. This script follows the README's intent: only
  guest VMs are relaxed.

### Known limits

- **API version.** The script calls the v4.0 endpoints, the lowest common
  version, which works from pc.2024.3. A guest hostname
  (`guestTools.guestInfo.dnsName`) and full guest OS name only arrive in the
  vmm v4.2 API, so v4.0 cannot provide them; the VM name is used as the
  hostname, as before.
- **Authentication.** HTTP Basic only. Prism Central also accepts API keys
  (`X-ntnx-api-key`), which this script does not use.
- **No software, services or vulnerabilities.** The v4 APIs read here have no
  installed-software or CVE data.

### Testing

The script compiles and passes `runzero script --validate`. Eleven fixture
scenarios in `tests/fixtures/` run the real runZero scanner against a local
fixture server that replays v4-shaped responses:

| Scenario | What it proves |
| --- | --- |
| `happy` | Every asset kind, field mapping, address filtering, category tags, boot time clamping, skipped malformed records, a host whose NIC call fails |
| `paged` | `$page` starts at 0 and advances, `$limit` carries `page_size`, and the walk stops at `totalAvailableResults` |
| `auth-failure` | A `401` ends the task in error and nothing else is requested |
| `empty` | No managed clusters and no VMs: zero assets and a successful run |
| `vm-page-failure` | A page failing mid-walk keeps earlier assets and ends in error |
| `optional-failures` | Categories `403` and ESXi `404` degrade without failing |
| `cvms` | Controller VM assets with `import_cvms` |
| `identity-after-migration` | A migrated, renamed, re-addressed VM keeps its id |
| `duplicate-rows` | A VM returned on two pages is reported once |
| `similar-names` | Two VMs with the same name and address on different clusters stay two assets |
| `rate-limited` | A `429` with `Retry-After` is retried and the run succeeds |

The harness runs every scenario twice and fails if the asset ids differ
between runs. It also checks that no id is emitted twice in one run.
`tests/gen_fixtures.py` regenerates the fixture files.

To run them, [download the runZero CLI](https://help.runzero.com/docs/custom-integration-scripts/#cli)
from your runZero console and set `RUNZERO_SCANNER` to its path. Run from the
root of `Jamie-runZero-Scripts`:

```bash
RUNZERO_SCANNER=/path/to/runzero python3 nutanix-prism-central-v4/tests/run.py
```

The runner reuses the fixture server, invariants and expectation checks from a
sibling [runzero-custom-integrations](https://github.com/runZeroInc/runzero-custom-integrations)
checkout (or the one named by
`RUNZERO_CUSTOM_INTEGRATIONS`).

**Not yet tested against a real Prism Central.** The fixture responses were
written from Nutanix's published v4 OpenAPI specifications and SDK models, not
captured from a live system. The first live run should confirm:

- that v4 `extId` values match the v2.0 uuids (asset id continuity);
- that `hypervisor.fullName` splits into a sensible OS version;
- what `guestTools.guestOsVersion` looks like in practice;
- how the ESXi VM list answers on a Prism Central with no ESXi clusters;
- which status Prism Central returns when it rate-limits a client.

### Documentation

- Nutanix v4 API reference: <https://www.nutanix.dev/api-reference-v4/>
- v4 OpenAPI specifications (paths, models, `$page` and `$limit` bounds, roles
  and rate limits): `https://developers.nutanix.com/api/v1/namespaces/{vmm|clustermgmt|prism}/versions/v4.0/yaml`
- Nutanix v4 SDK models with the JSON field names: <https://github.com/nutanix/ntnx-api-golang-clients>
- v4 general availability in pc.2024.3 and AOS 7.0: <https://www.nutanix.com/blog/announcing-the-v4-api-and-sdk-general-availability-in-pc-2024-3-aos-7-0>
- Prism Central rate limits: <https://nutanix.dev/2024/06/18/new-v4-api-and-sdk-features-in-prism-central-2024-1-and-aos-6-8>
