# Fixture tests

```bash
RUNZERO_SCANNER=/path/to/rumble-scanner python3 nutanix-prism-central-v4/tests/run.py          # every scenario
RUNZERO_SCANNER=/path/to/rumble-scanner python3 nutanix-prism-central-v4/tests/run.py happy    # one scenario
```

Run from the root of `Jamie-runZero-Scripts`. The scenario schema, substitution
tokens, `expect` keys and invariants are those of the
[runzero-custom-integrations fixture harness](https://github.com/runZeroInc/runzero-custom-integrations/blob/main/tests/README.md),
which `run.py` imports unchanged from a sibling checkout (or the one named by
`RUNZERO_CUSTOM_INTEGRATIONS`). Nothing from the harness is copied here.

Build a scanner from the platform source with:

```bash
cd platform/product/rumble-scanner && go build -tags recogNocloud,development -o /tmp/rumble-scanner .
```

The responses in `fixtures/` follow the v4.0 OpenAPI models for the vmm,
clustermgmt and prism namespaces (`{"data": [...], "metadata":
{"totalAvailableResults": N}}`). They were written from the published
specifications, not captured from a live Prism Central. `happy` also contains
one VM in the v4.1 NIC layout (`nicBackingInfo` and `nicNetworkInfo`).

Routes match on the raw query string, so a route can pin a page with
`"query_contains": "$page=1&$limit=2"`.

The fixture files are generated. Edit `gen_fixtures.py` rather than the JSON,
then run `python3 nutanix-prism-central-v4/tests/gen_fixtures.py`.
