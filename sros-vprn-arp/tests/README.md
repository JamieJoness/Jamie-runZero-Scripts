# Fixture tests

```bash
RUNZERO_SCANNER=/path/to/runzero python3 sros-vprn-arp/tests/run.py          # every scenario
RUNZERO_SCANNER=/path/to/runzero python3 sros-vprn-arp/tests/run.py happy    # one scenario
```

Run from the root of `Jamie-runZero-Scripts`. The scenario schema, substitution
tokens, `expect` keys and invariants are those of the
[runzero-custom-integrations fixture harness](https://github.com/runZeroInc/runzero-custom-integrations/blob/main/tests/README.md),
which `run.py` imports from a sibling checkout (or the one named by
`RUNZERO_CUSTOM_INTEGRATIONS`). Only the SNMP agent and the runner extension
that starts it live here, under `snmp_harness/`.

`RUNZERO_SCANNER` is the path to the runZero CLI, which you can
[download from your runZero console](https://help.runzero.com/docs/custom-integration-scripts/#cli).

## SNMP scenarios (UDP, SNMPv3 USM)

`sros-vprn-arp.star` speaks SNMPv3 over `socket.udp` and makes
no HTTP requests either. A scenario that declares a top-level `snmp` block
starts one or more agents from `snmp_harness/snmp_server.py` (RFC 3414 USM,
authNoPriv, MD5/SHA-1/SHA-256) and expands `$SNMP_HOST` / `$SNMP_PORT`, plus
`$SNMP_PORT_2`, `$SNMP_PORT_3` ... when the block lists several `agents`:

```jsonc
"kwargs": {"hosts": "$SNMP_HOST:$SNMP_PORT", "username": "runzero",
           "auth_protocol": "sha1", "auth_password": "fixture-pass"},
"snmp": {
  "engine_id": "80000bbe03001122334455",
  "users": [{"name": "runzero", "auth": "sha1", "password": "fixture-pass"}],
  "contexts": {
    "": {"system": {"name": "pe1", "descr": "TiMOS-C-22.10.R1"},
         "vrtrs": [{"id": 2, "name": "CUST-A", "type": 2, "service_id": 100}]},
    "vprn100": {"interfaces": [{"ifindex": 3, "name": "to-cust-a", "mac": "00:16:4d:00:00:03"}],
                "arp": [{"ifindex": 3, "ip": "10.100.0.10", "mac": "00:50:56:aa:bb:01", "type": 3}]}
  }
}
```

Each context is a MIB view: raw `oids` (typed values, or bare strings and
ints) plus the shorthands `system`, `vrtrs`, `interfaces`, `arp`, `arp_media`
and `arp_range`, which expand to the standard tables the integration walks. The
agent models the USM behaviour a client has to survive: engine discovery
reports, unknown user, wrong digest, the time window (`start_out_of_window`
forces one resync), unknown contexts (a report, or `authorizationError` with
`"unknown_context": "authorization_error"`), replies trimmed to
`max_reply_bytes` (1400, the SR OS default) and, with `trim_partial_row`, a
partial final row on every trimmed page. `drop_all` and `drop_first` model
silence.

Requests are recorded with method `SNMP` and `path` set to `<PDU> <context>`
(`GETBULK vprn100`, `GET`, `DISCOVERY`, `BAD-DIGEST`, `TIME-WINDOW`), with the
first varbind OID as the body, so `requests_include` can assert which table was
walked in which context. The agent was cross-checked against net-snmp's
`snmpbulkwalk -v3`.
