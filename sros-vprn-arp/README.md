# Custom Integration: SR OS VPRN ARP

Reads the ARP and IPv6 neighbor tables of **every VPRN** on SR OS routers
(7750 SR, 7250 IXR, 7210 SAS, VSR) over SNMPv3 and imports each IP-to-MAC pair
as an endpoint asset, tagged with the VPRN, the router and the interface it was
learned on.

This closes a specific gap. runZero only learns a host's MAC address when an
Explorer shares a broadcast domain with it. In a network segmented into VRFs
(VPRNs in SR OS terms) that is rarely true, and the native SNMP probe uses one
SNMP context per credential, so it only ever reads the ARP table of the routing
instance it authenticated against. The gateway router, however, holds a fresh
ARP entry for every live host in every VPRN it serves. This integration walks
those tables, one SNMP context per VPRN, and the MAC lands on the asset runZero
already scanned over layer 3, or on a new endpoint asset if nothing scanned it.

## How it works

1. **Engine discovery and authentication.** SNMPv3 USM is implemented in the
   script itself over the Explorer's `socket.udp` module: engine discovery, key
   localisation (RFC 3414 A.2), HMAC-MD5-96, HMAC-SHA-96 and HMAC-192-SHA-256
   (RFC 7860), time window resynchronisation and GETBULK with `tooBig` backoff.
   Every data reply is HMAC verified. Only `auth-no-privacy` is supported: the
   Starlark runtime has no AES or DES primitive, so `privacy` cannot be spoken.
2. **VPRN discovery.** One walk of `vRtrConfTable` (TIMETRA-VRTR-MIB,
   `1.3.6.1.4.1.6527.3.1.2.3.1`) in the system context returns every virtual
   router with its type and service id. SR OS exposes each VPRN's standard MIB
   tables in an SNMP context named `vprn<service-id>`, so no per-VPRN
   configuration is needed beyond the access group entry below. If the view
   does not include TIMETRA-VRTR-MIB, list the service ids in `vprn_ids`.
3. **Per context.** `ipNetToPhysicalTable` (IP-MIB, IPv4 and IPv6) is walked
   with the `PhysAddress` and `Type` columns in lockstep, so a table costs one
   GETBULK round trip per page rather than one per column. Routers that only
   implement the older `ipNetToMediaTable` are read through that instead. With
   interface resolution enabled, `ifName` and `ifPhysAddress` are walked once
   per context to name the interface and to drop the router's own addresses.
4. **Folding.** Entries are keyed on MAC across every router and context, so a
   host seen by a redundant PE pair, or with an IPv4 and an IPv6 entry, becomes
   one asset carrying all of its addresses and every router that saw it.

Request budget per router: 2 requests for discovery and the system group, 1 or
2 for `vRtrConfTable`, then per context about 1 request per 20 to 40 ARP
entries plus 1 for the interface table. A router with 30 VPRNs and 5,000 ARP
entries is roughly 250 requests, a few seconds with the default timeouts.

## runZero requirements

- Superuser access to the [Custom Integrations configuration](https://console.runzero.com/custom-integrations) in runZero.
- An **Explorer** with UDP/161 reachability to each router's management
  address (in-band or out-of-band). Console-hosted runs cannot reach private
  address space, so the task must be assigned to an Explorer.

## SR OS requirements

- An SR OS release that implements `ipNetToPhysicalTable` or
  `ipNetToMediaTable` inside VPRN contexts. Every release still in support does;
  the integration falls back from one to the other automatically.
- An SNMPv3 user with `auth-no-privacy` access and an access group that can read
  the system context **and** the VPRN contexts. The authentication protocol
  must be one of HMAC-MD5-96, HMAC-SHA-96 (`sha` in classic CLI) or
  HMAC-SHA-256. SHA-224, SHA-384 and SHA-512 are not supported because the
  runtime does not provide those digests.
- The access group's read view must include `1.3.6.1.2.1` (system, IF-MIB and
  IP-MIB) and `1.3.6.1.4.1.6527.3.1.2.3.1` (TIMETRA-VRTR-MIB `vRtrConfTable`).

### Configuring the SNMPv3 user on the router

MD-CLI (SR OS 21 and later). Replace the key and adjust names to your
standards; verify the exact syntax against the System Management Guide for your
release.

```
/configure system security snmp view "runzero-ro" subtree "1.3.6.1.2.1" { mask ff type included }
/configure system security snmp view "runzero-ro" subtree "1.3.6.1.4.1.6527.3.1.2.3.1" { mask ff type included }
/configure system security snmp access group "runzero-ro" context "" security-model usm security-level auth-no-privacy { read "runzero-ro" }
/configure system security snmp access group "runzero-ro" context "vprn" security-model usm security-level auth-no-privacy { prefix-match prefix read "runzero-ro" }
/configure system security user-params local-user user "runzero" {
    access { snmp true }
    snmp {
        group "runzero-ro"
        authentication { authentication-protocol hmac-sha1-96 authentication-key "<password>" }
    }
}
```

Classic CLI:

```
configure system security snmp
    view "runzero-ro" subtree 1.3.6.1.2.1 mask ff type included
    view "runzero-ro" subtree 1.3.6.1.4.1.6527.3.1.2.3.1 mask ff type included
    access group "runzero-ro" security-model usm security-level auth-no-privacy read "runzero-ro"
    access group "runzero-ro" security-model usm security-level auth-no-privacy context vprn prefix read "runzero-ro"
configure system security user "runzero"
    access snmp
    snmp
        authentication hmac-sha1-96 <password> privacy none
        group "runzero-ro"
```

The second `access group` line is the one that matters for VPRNs: `context vprn`
with prefix matching grants the group every `vprn<id>` context. Without it the
router answers each VPRN context with `authorizationError` and the integration
reports "no context could be read" with this hint.

Confirm from the Explorer host before creating the task (net-snmp syntax):

```bash
snmpbulkwalk -v3 -l authNoPriv -u runzero -a SHA -A '<password>' -On <router> 1.3.6.1.4.1.6527.3.1.2.3.1.1.29
snmpbulkwalk -v3 -l authNoPriv -u runzero -a SHA -A '<password>' -n vprn100 -On <router> 1.3.6.1.2.1.4.35.1.4
```

The first lists `vRtrServiceId` for every virtual router (0 for Base and
management). The second prints the ARP and neighbor table of VPRN 100. If it
answers `Bad context specified` or `authorizationError`, fix the access group
before going further.

## Steps

### runZero configuration

1. [Create the Custom Integration](https://console.runzero.com/custom-integrations/new).
   - Add a Name and Icon for the integration (e.g., "SR OS VPRN ARP").
   - Toggle `Enable custom integration script` to input the finalized script.
   - Click `Validate` to ensure it has valid syntax.
   - Click `Save` to create the Custom Integration.
2. [Create the Credential for the Custom Integration](https://console.runzero.com/credentials).
   - Select the type `Custom Integration Script Secrets`.
   - Fill in the parameters below.
3. [Create the Custom Integration task](https://console.runzero.com/ingest/custom/).
   - Select the Credential and the Custom Integration created above.
   - Select the **Explorer** that can reach the routers' management addresses.
   - Set the schedule. ARP entries on SR OS age out after four hours by default
     (`arp-timeout`), and neighbor entries sooner, so a run every hour or two
     finds more hosts than a nightly one. Scheduling it shortly after the scan
     task that covers the VPRN subnets is ideal: the scan traffic itself makes
     the gateway resolve every live host.
   - Leave **Exclude unknown assets** off to create endpoint assets for hosts
     runZero has never scanned, or turn it on to only add MACs to existing assets.

### Parameters

| Key | Required | Default | Description |
| --- | --- | --- | --- |
| `hosts` | yes | | Routers to poll, one per line or comma separated, as `host` or `host:port`. IPv6 literals go in brackets: `[2001:db8::1]:161`. |
| `port` | no | `161` | Default SNMP port for entries without one. |
| `username` | yes | | SNMPv3 USM user name. |
| `auth_protocol` | yes | `sha1` | `sha1`, `sha256` or `md5`. `sha` is accepted as an alias for `sha1`. |
| `auth_password` | yes | | Authentication password (secret). |
| `include_base_router` | no | `true` | Also read the Base routing instance through the default context. |
| `vprn_ids` | no | | Comma separated VPRN service ids to poll instead of every VPRN. Also used when `vRtrConfTable` cannot be read. |
| `collect_interfaces` | no | `true` | Walk `ifName` and `ifPhysAddress` per context to name interfaces and drop the router's own addresses. |
| `report_routers` | no | `true` | Import one asset per router with its system name, SR OS version and the VPRNs read. |
| `scope` | no | `default` | Namespace in the asset ids. Change it only when running several copies against unrelated networks. |
| `max_repetitions` | no | `25` | Rows per GETBULK. SR OS trims replies to its configured SNMP packet size (1500 bytes by default), so larger values rarely help. |
| `max_addresses_per_mac` | no | `32` | A MAC seen with more addresses than this is a gateway, proxy-ARP or anycast address and is skipped. |
| `timeout` | no | `5` | Seconds to wait for each reply. |
| `retries` | no | `2` | Retransmissions after a timeout. |

### What's next?

- Search the inventory with `source:custom tag:sros-vprn-arp` for everything
  this integration touched. Endpoint records carry the attribute category
  `endpoint` and the routers carry `router`, both visible on the asset page.
- Per-VPRN views: `sros_contexts:"CUST-A"` or `sros_vprn_ids:100`. Per-router:
  `sros_routers:pe1`. The interface an entry was learned on is in
  `sros_interfaces`, as `<context>:<ifName>`.
- Run this after the scan task that covers the VPRN subnets. A scanned asset
  that had no MAC gains one on the first run.

## Running it from the command line

```bash
runzero script --filename sros-vprn-arp/sros-vprn-arp.star \
  --custom-integration-id <uuid> --output /tmp/sros-arp --overwrite \
  --kwargs hosts=10.0.0.1 \
  --kwargs username=runzero \
  --kwargs auth_protocol=sha1 \
  --kwargs auth_password='<password>'
```

The log prints one line per context (`pe1: CUST-A (ipNetToPhysicalTable): 412
entries, 398 kept`) and a summary with the number of SNMP requests, timeouts and
each reason an entry was dropped.

## Asset identity

Two populations are imported.

### Routers

- Target entity: one SR OS chassis.
- Source ID field: the SNMPv3 authoritative engine id, as returned by engine
  discovery.
- Documentation evidence: RFC 3411 section 3.1.1.1; SR OS derives the engine id
  from the chassis and it persists across reboots and renames (SR OS System
  Management Guide, "SNMP engine ID").
- Uniqueness scope: global.
- Cardinality: one engine id per router.
- Stability: survives reboot, rename, address change and software upgrade. It
  changes if the operator sets a new engine id by hand or the chassis is
  replaced, which is a new device.
- Reuse behavior: not reused.
- Presence: always present; without it authentication is impossible.
- Final runZero ID: `sros-vprn-arp:<scope>:router:<engine-id-hex>`
- Missing-ID behavior: not applicable.
- Match behavior: integration-wide `no-mac-break no-ip-break no-name-break`.
  The id is authoritative; a changed management address or system name must
  not block the merge.
- Verdict: authoritative.

### Endpoints

- Target entity: one host seen in a router's ARP or neighbor table.
- Source ID field: the MAC address of the entry, the only identifier an ARP
  entry has.
- Documentation evidence: IP-MIB `ipNetToPhysicalPhysAddress` (RFC 4293) and
  `ipNetToMediaPhysAddress`. The index is interface plus address; nothing in the
  row identifies the host beyond its MAC.
- Uniqueness scope: a MAC is unique on a segment, not globally. Locally
  administered and randomised addresses can repeat.
- Cardinality: one row per address; the integration folds all rows for one MAC
  across every router and context into one record.
- Stability: stable for a physical NIC; a randomised client MAC changes.
- Reuse behavior: a MAC can be reassigned to another device.
- Presence: entries with an empty, zero, broadcast or multicast MAC are skipped.
- Final runZero ID: `sros-vprn-arp:<scope>:endpoint:<mac>`
- Missing-ID behavior: skipped.
- Match behavior: `assetTypeBehavior` `endpoint: no-id-match no-id-break`. The
  id never drives or blocks a merge; correlation is by MAC and address, which
  is exactly the signal an off-subnet scan is missing.
- Verdict: derived, non-authoritative, by design.

## Notes

### What is imported

Endpoints: `networkInterfaces` with the MAC and every IPv4 and IPv6 address
seen for it (link-local, loopback, unspecified and APIPA addresses are dropped),
tag `sros-vprn-arp`, attribute category `endpoint`, and custom attributes
`sros_addresses`, `sros_routers`, `sros_contexts` (VPRN names), `sros_vprn_ids`,
`sros_interfaces` (`<context>:<ifName>`) and `sros_entry_types` (`dynamic`,
`static`, `other`).

Routers: hostname from `sysName`, the management address, `os` SR OS,
`osVersion` parsed from `sysDescr` (`TiMOS-C-22.10.R1` gives `22.10.R1`),
device type Router, and custom attributes `sros_engine_id`,
`sros_sys_descr`, `sros_sys_object_id`, `sros_vprns`, `sros_contexts_read` and
`sros_contexts_failed`.

### What is filtered

- Entries of type `invalid(2)` and `local(5)`.
- Entries whose MAC equals the `ifPhysAddress` of the interface they sit on,
  which are the router's own addresses. Needs `collect_interfaces`.
- Empty, all-zero, broadcast and multicast MACs.
- Addresses that cannot identify a host: link-local, loopback, APIPA.
- A MAC seen with more than `max_addresses_per_mac` addresses, which is a
  gateway, proxy-ARP responder or anycast address rather than one host. The
  first twenty are named in the log.

### Failure behaviour

A router that cannot be read ends the task in error after every readable
router has been imported, so an unreachable router or a rejected credential is
visible rather than looking like an empty estate. A single VPRN context that
fails on an otherwise readable router is logged and recorded in
`sros_contexts_failed` on that router's asset. A router whose SNMP port answers
with ICMP port unreachable aborts the run with the socket error, which the
runtime does not let the script catch.

### Known limits

- `auth-no-privacy` only. If policy mandates `privacy`, collect the same tables
  with an external script and upload them through the runZero import API.
- Overlapping address space between VPRNs is not disambiguated: runZero matches
  on address, so two VPRNs that both contain `10.1.2.3` would correlate those
  entries to the same scanned asset.
- ARP only covers subnets directly attached to the VPRN's interfaces. Hosts
  behind a further router are not in the table.
- The management router (`vRtrID` 4095) is not polled.

### Testing

Fixture scenarios live in `tests/fixtures/` and run against the SNMPv3 agent in
`tests/snmp_harness/snmp_server.py`, which was cross-checked against
net-snmp. The SNMPv3 client in the script was additionally run against a real
net-snmp agent (SHA-1 and MD5 users, wrong password, unknown user). It has not
yet been run against SR OS hardware; the first live run should confirm the
`vRtrConfTable` row types and that `ipNetToPhysicalTable` is populated inside
the VPRN contexts on the customer's release.

The runner borrows the HTTP fixture server, invariants and expectation checks
from a sibling [runzero-custom-integrations](https://github.com/runZeroInc/runzero-custom-integrations)
checkout (or the one named by `RUNZERO_CUSTOM_INTEGRATIONS`); see
[tests/README.md](./tests/README.md) for the `snmp` scenario block. Set
`RUNZERO_SCANNER` to the path of the runZero CLI, which you can
[download from your runZero console](https://help.runzero.com/docs/custom-integration-scripts/#cli),
and run from the root of `Jamie-runZero-Scripts`:

```bash
RUNZERO_SCANNER=/path/to/runzero python3 sros-vprn-arp/tests/run.py
```

### Documentation

- SR OS Layer 3 Services Guide, "SNMP management" (VPRN SNMP contexts).
- SR OS System Management Guide, "Configuring access options" and the SNMP
  command reference (`access group ... context vprn prefix-match`).
- TIMETRA-VRTR-MIB (`vRtrConfTable`, `vRtrType`, `vRtrServiceId`).
- RFC 3414 (USM), RFC 7860 (SHA-2 authentication), RFC 3416 (GETBULK), RFC 4293 (IP-MIB).
