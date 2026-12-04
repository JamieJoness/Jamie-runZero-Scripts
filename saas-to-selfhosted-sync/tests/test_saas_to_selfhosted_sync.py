#!/usr/bin/env python3
"""Offline checks for saas_to_selfhosted_sync.py.

  python3 -B saas-to-selfhosted-sync/tests/test_saas_to_selfhosted_sync.py -v

No runZero console or credentials are needed and nothing is installed: the
`requests` module is replaced with an in-memory SaaS console and self-hosted
console, so the script's real control flow runs end to end. The scenarios pin
the task searches it issues, the custom integration name matching, the UUID
re-stamping of custom integration task data, and the import upload.
"""

import gzip
import io
import json
import os
import sys
import tempfile
import time
import types
import unittest
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT_DIR = os.path.dirname(HERE)

SAAS_CID = "11111111-1111-4111-8111-111111111111"
SELF_CID = "22222222-2222-4222-8222-222222222222"
OTHER_SAAS_CID = "33333333-3333-4333-8333-333333333333"
NOW = int(time.time())

SAAS = "https://saas.example/api/v1.0"
SELF = "https://self.example/api/v1.0"
SITE_ID = "bbbbbbbb-0000-4000-8000-000000000001"


def gz_lines(records):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for record in records:
            gz.write(json.dumps(record).encode() + b"\n")
    return buf.getvalue()


# Console-run custom integration task data: the config record carries the
# integration UUID, most results do not.
ILLUMIO_DATA = gz_lines([
    {"type": "config", "ts": NOW, "probes": ["custom"],
     "params": {"custom-integration-id": SAAS_CID, "_custom-integration-id": SAAS_CID, "exclude-unknown": "false"}},
    {"type": "result", "ts": NOW, "probe": "custom", "info": {"id": "/orgs/1/workloads/a", "hostnames": "web01"}},
    {"type": "result", "ts": NOW, "probe": "custom", "info": {"id": "/orgs/1/workloads/b", "hostnames": "web02"}},
    {"type": "status", "ts": NOW, "level": "info", "message": "done"},
    {"type": "result", "ts": NOW, "probe": "custom", "info": {"id": "/orgs/1/workloads/c", "_custom-integration-id": SAAS_CID}},
    {"type": "result", "ts": NOW, "probe": "custom", "info": {"id": "x", "_custom-integration-id": OTHER_SAAS_CID}},
])
SCAN_DATA = gz_lines([
    {"type": "config", "ts": NOW, "probes": ["arp"], "params": {"tcp-ports": "defaults"}},
    {"type": "result", "ts": NOW, "probe": "arp", "host": "10.0.0.1", "info": {"mac": "00:11:22:33:44:55"}},
])
CROWDSTRIKE_DATA = gz_lines([
    {"type": "config", "ts": NOW, "probes": ["crowdstrike"], "params": {}},
    {"type": "result", "ts": NOW, "probe": "crowdstrike", "info": {"id": "aid-1"}},
])

TASKS = {
    "scan-task": {"id": "aaaaaaaa-0000-4000-8000-000000000001", "name": "Nightly scan", "type": "scan",
                  "status": "processed", "created_at": NOW - 600, "updated_at": NOW - 300, "source_id": 1,
                  "params": {"tcp-ports": "defaults"}, "site_name": "HQ", "recur": False},
    "illumio-cloud": {"id": "aaaaaaaa-0000-4000-8000-000000000002", "name": "Illumio sync", "type": "connector",
                      "status": "processed", "created_at": NOW - 500, "updated_at": NOW - 200, "source_id": -1,
                      "custom_integration_id": None,
                      "params": {"custom-integration-id": SAAS_CID, "_custom-integration-id": SAAS_CID},
                      "site_name": "HQ", "recur": False},
    "illumio-explorer": {"id": "aaaaaaaa-0000-4000-8000-000000000003", "name": "Illumio via explorer", "type": "scan",
                         "status": "processed", "created_at": NOW - 400, "updated_at": NOW - 100, "source_id": -1,
                         "params": {"connector-explorer-mode": "true", "custom-integration-id": SAAS_CID},
                         "site_name": "HQ", "recur": False},
    "unmapped": {"id": "aaaaaaaa-0000-4000-8000-000000000004", "name": "Other integration", "type": "connector",
                 "status": "processed", "created_at": NOW - 300, "updated_at": NOW - 50, "source_id": -1,
                 "params": {"custom-integration-id": OTHER_SAAS_CID}, "site_name": "HQ", "recur": False},
    "crowdstrike": {"id": "aaaaaaaa-0000-4000-8000-000000000005", "name": "CrowdStrike sync", "type": "connector",
                    "status": "processed", "created_at": NOW - 200, "updated_at": NOW - 20, "source_id": 4,
                    "params": {}, "site_name": "HQ", "recur": False},
    "recurring-parent": {"id": "aaaaaaaa-0000-4000-8000-000000000006", "name": "Illumio parent", "type": "connector",
                         "status": "processed", "created_at": NOW - 100, "updated_at": NOW - 10, "source_id": -1,
                         "params": {"custom-integration-id": SAAS_CID}, "recur": True, "parent_id": None},
}
TASK_DATA = {
    TASKS["scan-task"]["id"]: SCAN_DATA,
    TASKS["illumio-cloud"]["id"]: ILLUMIO_DATA,
    TASKS["illumio-explorer"]["id"]: ILLUMIO_DATA,
    TASKS["unmapped"]["id"]: ILLUMIO_DATA,
    TASKS["crowdstrike"]["id"]: CROWDSTRIKE_DATA,
}

calls = {"searches": [], "imports": []}


class FakeResponse:
    def __init__(self, status, body=b"", headers=None, json_body=None):
        self.status_code = status
        self.headers = headers or {}
        if json_body is not None:
            body = json.dumps(json_body).encode()
            self.headers.setdefault("Content-Type", "application/json")
        self.content = body
        self.text = body.decode(errors="replace")

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def saas_task_list(search):
    """Mimic the console: type:scan excludes Explorer-run connectors and
    type:connector includes them."""
    calls["searches"].append(search)
    out = []
    for task in TASKS.values():
        is_connector = task["type"] == "connector" or task["params"].get("connector-explorer-mode") == "true"
        if search.startswith("type:scan") and is_connector:
            continue
        if search.startswith("type:connector") and not is_connector:
            continue
        out.append(task)
    return out


def route(method, url, params=None, data=None, **_):
    params = params or {}
    if url.startswith(SAAS):
        path = url[len(SAAS):]
        if path == "/org":
            return FakeResponse(200, json_body={"id": "org-saas", "name": "SaaS Org"})
        if path == "/org/tasks":
            return FakeResponse(200, json_body=saas_task_list(params.get("search", "")))
        if path == "/org/custom-integrations":
            return FakeResponse(200, json_body=[{"id": SAAS_CID, "name": "Illumio Core"},
                                                {"id": OTHER_SAAS_CID, "name": "Netskope"}])
        if path.startswith("/org/tasks/") and path.endswith("/data"):
            tid = path.split("/")[3]
            return FakeResponse(303, headers={"Location": f"https://bucket.example/{tid}.json.gz"})
    if url.startswith(SELF):
        path = url[len(SELF):]
        if path == "/org":
            return FakeResponse(200, json_body={"id": "org-self", "name": "Self Org"})
        if path == "/org/sites":
            return FakeResponse(200, json_body=[{"id": SITE_ID, "name": "Primary"}])
        if path == "/org/custom-integrations":
            return FakeResponse(200, json_body={"data": [{"id": SELF_CID, "name": "illumio core"}]})
        if method == "PUT" and path == f"/org/sites/{SITE_ID}/import":
            calls["imports"].append({"name": params.get("name"), "data": data})
            return FakeResponse(200, json_body={"id": str(uuid.uuid4()), "status": "new"})
    raise AssertionError(f"unexpected call {method} {url}")


def fake_get(url, **kwargs):
    tid = url.rsplit("/", 1)[1].replace(".json.gz", "")
    return FakeResponse(200, body=TASK_DATA[tid])


class FakeSession:
    def __init__(self):
        self.headers = {}
        self.verify = True

    def request(self, method, url, **kwargs):
        return route(method, url, **kwargs)


sys.modules["requests"] = types.SimpleNamespace(
    Session=FakeSession, Response=FakeResponse, get=fake_get, RequestException=Exception,
    packages=types.SimpleNamespace(urllib3=types.SimpleNamespace(disable_warnings=lambda: None)),
)
sys.path.insert(0, SCRIPT_DIR)

os.environ["RUNZERO_SOURCE_BASE_URL"] = SAAS
os.environ["RUNZERO_SOURCE_TOKEN"] = "OT-saas"
os.environ["RUNZERO_TARGET_BASE_URL"] = SELF
os.environ["RUNZERO_TARGET_TOKEN"] = "OT-self"

import saas_to_selfhosted_sync as sync  # noqa: E402


def read_records(gz_bytes):
    with gzip.GzipFile(fileobj=io.BytesIO(gz_bytes)) as gz:
        return [json.loads(line) for line in gz if line.strip()]


class SyncTests(unittest.TestCase):
    def setUp(self):
        calls["searches"].clear()
        calls["imports"].clear()
        tmp = tempfile.mkdtemp()
        sync.STATE_FILE = os.path.join(tmp, "state.json")
        sync.LOG_FILE = os.path.join(tmp, "sync.log")
        sync.LOG_LEVEL = "ERROR"
        sync.DRY_RUN = False
        sync.SYNC_CONNECTOR_TASKS = True
        sync.CONNECTOR_TASK_SEARCH = "type:connector"
        sync.CUSTOM_INTEGRATION_MAP = {}

    def test_restamp_rewrites_config_and_results(self):
        out, stamped = sync.restamp_custom_integration(ILLUMIO_DATA, SAAS_CID, SELF_CID)
        recs = read_records(out)
        self.assertEqual(recs[0]["params"]["custom-integration-id"], SELF_CID)
        self.assertEqual(recs[0]["params"]["_custom-integration-id"], SELF_CID)
        self.assertEqual(recs[0]["params"]["exclude-unknown"], "false")
        # Unstamped custom results get the target UUID and the SaaS UUID is replaced.
        for rec in recs[1:5]:
            if rec["type"] == "result":
                self.assertEqual(rec["info"]["_custom-integration-id"], SELF_CID)
        # A record from a different integration is left alone, as are non-result records.
        self.assertEqual(recs[5]["info"]["_custom-integration-id"], OTHER_SAAS_CID)
        self.assertEqual(recs[3]["type"], "status")
        self.assertEqual(stamped, 4)

    def test_restamp_accepts_plain_jsonl(self):
        plain = gzip.decompress(ILLUMIO_DATA)
        out, _ = sync.restamp_custom_integration(plain, SAAS_CID, SELF_CID)
        self.assertEqual(out[:2], b"\x1f\x8b")
        self.assertEqual(read_records(out)[0]["params"]["custom-integration-id"], SELF_CID)

    def test_peek_reads_config_uuid(self):
        self.assertEqual(sync.peek_custom_integration_id(ILLUMIO_DATA), SAAS_CID)
        self.assertEqual(sync.peek_custom_integration_id(SCAN_DATA), "")

    def test_task_classification(self):
        self.assertEqual(sync.task_kind(TASKS["scan-task"]), "scan")
        self.assertEqual(sync.task_kind(TASKS["illumio-cloud"]), "custom")
        self.assertEqual(sync.task_kind(TASKS["illumio-explorer"]), "custom")
        self.assertEqual(sync.task_kind(TASKS["crowdstrike"]), "connector")
        self.assertEqual(sync.task_custom_integration_id(TASKS["illumio-explorer"]), SAAS_CID)
        self.assertEqual(sync.task_custom_integration_id({"custom_integration_id": sync.NIL_UUID, "params": {}}), "")

    def test_mapper_override_and_name_match(self):
        mapper = sync.IntegrationMapper({SAAS_CID: "Illumio Core", OTHER_SAAS_CID: "Netskope"},
                                        {SELF_CID: "illumio core"})
        self.assertEqual(mapper.resolve(SAAS_CID)[0], SELF_CID)
        self.assertEqual(mapper.resolve(OTHER_SAAS_CID)[0], "")
        sync.CUSTOM_INTEGRATION_MAP = {"Netskope": "Illumio Core"}
        mapper = sync.IntegrationMapper({OTHER_SAAS_CID: "Netskope"}, {SELF_CID: "Illumio Core"})
        self.assertEqual(mapper.resolve(OTHER_SAAS_CID)[0], SELF_CID)
        # UUID -> UUID overrides work even when neither console can list integrations.
        sync.CUSTOM_INTEGRATION_MAP = {OTHER_SAAS_CID: SELF_CID}
        mapper = sync.IntegrationMapper(None, None)
        self.assertEqual(mapper.resolve(OTHER_SAAS_CID)[0], SELF_CID)

    def test_full_run(self):
        rc = sync.main()
        self.assertEqual(rc, 1)  # the unmapped integration counts as a failure
        self.assertEqual(calls["searches"], ["type:scan", "type:connector"])
        imported = {i["name"]: i["data"] for i in calls["imports"]}
        self.assertEqual(set(imported), {"Nightly scan", "Illumio sync", "Illumio via explorer", "CrowdStrike sync"})
        for name in ("Illumio sync", "Illumio via explorer"):
            recs = read_records(imported[name])
            self.assertEqual(recs[0]["params"]["custom-integration-id"], SELF_CID)
            self.assertTrue(all(rec["info"]["_custom-integration-id"] == SELF_CID
                                for rec in recs if rec["type"] == "result" and rec["info"].get("id", "").startswith("/orgs")))
        # Scan and built-in integration data pass through untouched.
        self.assertEqual(imported["Nightly scan"], SCAN_DATA)
        self.assertEqual(imported["CrowdStrike sync"], CROWDSTRIKE_DATA)
        with open(sync.STATE_FILE) as fh:
            state = json.load(fh)["synced_tasks"]
        self.assertNotIn(TASKS["unmapped"]["id"], state)
        self.assertEqual(state[TASKS["illumio-cloud"]["id"]]["custom_integration"], {"source": SAAS_CID, "target": SELF_CID})
        # Second run: mapped tasks are remembered, only the unmapped task is retried and fails again.
        calls["imports"].clear()
        sync.main()
        self.assertEqual(calls["imports"], [])

    def test_connector_sync_disabled_keeps_old_behaviour(self):
        sync.SYNC_CONNECTOR_TASKS = False
        self.assertEqual(sync.main(), 0)
        self.assertEqual(calls["searches"], ["type:scan"])
        self.assertEqual([i["name"] for i in calls["imports"]], ["Nightly scan"])

    def test_dry_run_imports_nothing(self):
        sync.DRY_RUN = True
        self.assertEqual(sync.main(), 0)
        self.assertEqual(calls["imports"], [])


if __name__ == "__main__":
    unittest.main()
