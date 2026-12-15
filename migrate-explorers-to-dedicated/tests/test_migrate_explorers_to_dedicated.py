"""Exercise the CSV, HTTP client and journal against two in-memory consoles."""

import csv
import io
import json
import os
import ssl
import sys
import tempfile
import unittest
import uuid
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import migrate_explorers_to_dedicated as migration


HOST = "example-tenant.runzero.com"
COLUMNS = ("console organization site explorer_name status last_checkin os arch version "
           "internal_ip external_ip created_at explorer_id organization_id site_id").split()


def uid(n):
    return str(uuid.UUID(int=n))


class Response(io.BytesIO):
    def __init__(self, value=None, status=200):
        super().__init__(json.dumps(value).encode() if value is not None else b"")
        self.status = status


class ExplorerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name) / "private"
        self.csv = Path(tmp.name) / "approved.csv"
        self.env = {"RZ_TARGET_URL": f"https://{HOST}/api/v1.0/",
                    "RZ_SOURCE_ACCOUNT_TOKEN": "CT-test-source", "RZ_TARGET_ACCOUNT_TOKEN": "CT-test-destination"}
        self.output = io.StringIO()
        self.calls = []
        self.moves = []
        self.busy = set()
        self.post_error = None
        self.connection_delay = 0
        self.never_connect = False
        self.change_after_move = False
        self.org, self.explorers, self.tasks = {}, {}, {}
        for host in (migration.US, HOST):
            for n in range(1, 19):
                org = uid(100 + n % 3)
                eid = uid(n)
                site = uid(1000 + n) if n % 2 else migration.NIL
                self.org[host, org] = {"id": org, "name": f"Region {n % 3}", "parent_id": migration.NIL,
                                       "download_token": "DT" + org.replace("-", "")[-28:]}
                self.explorers[host, eid] = {
                    "id": eid, "organization_id": org, "site_id": site, "name": f"Device {n}",
                    "host_id": f"machine-{n}", "connected": host == migration.US,
                    "initializing": 0, "inactive": False, "os": "linux", "arch": "amd64",
                }
                self.tasks[host, eid] = [{
                    "id": uid(200 + n), "organization_id": org, "agent_id": eid, "site_id": uid(1000 + n),
                    "type": "scan", "name": "Existing schedule", "recur": True, "recur_frequency": "weekly",
                    "start_time": 1700000000, "grace_period": 300, "status": "active" if n % 2 else "paused",
                    "recur_next": 100 if host == HOST else 200,
                    "params": {"example-option": "private-setting", "task-last-started-at": host},
                }]
        self.write_csv([1])
        network = patch("urllib.request.OpenerDirector.open", side_effect=self.respond)
        network.start()
        self.addCleanup(network.stop)
        sleep = patch.object(migration.time, "sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def write_csv(self, numbers, delimiter=",", offline=()):
        with self.csv.open("w", encoding="utf-8-sig", newline="") as out:
            writer = csv.DictWriter(out, COLUMNS, delimiter=delimiter)
            writer.writeheader()
            for n in numbers:
                agent = self.explorers[migration.US, uid(n)]
                name = self.org[migration.US, agent["organization_id"]]["name"]
                writer.writerow({"console": "West", "organization": name, "site": "Primary",
                                 "explorer_name": agent["name"], "status": "offline" if n in offline else "online",
                                 "explorer_id": agent["id"],
                                 "organization_id": agent["organization_id"], "site_id": agent["site_id"]})

    def connect(self, eid):
        self.explorers[migration.US, eid]["connected"] = False
        self.explorers[HOST, eid]["connected"] = True

    def respond(self, req, timeout):
        url = urlsplit(req.full_url)
        host = url.hostname
        self.assertIn(host, (migration.US, HOST))
        self.assertEqual(url.scheme, "https")
        side = "SOURCE" if host == migration.US else "TARGET"
        self.assertEqual(req.get_header("Authorization"), "Bearer " + self.env[f"RZ_{side}_ACCOUNT_TOKEN"])
        path = url.path.removeprefix("/api/v1.0")
        query = parse_qs(url.query)
        if path == "/account/orgs":
            self.assertEqual((host, req.get_method(), query), (HOST, "GET", {}))
            self.calls.append((host, "GET", path, ""))
            return Response([org for (h, _), org in self.org.items() if h == HOST])
        self.assertTrue(url.path.startswith("/api/v1.0/org"))
        org = query["_oid"][0]
        self.calls.append((host, req.get_method(), path, org))
        if req.get_method() != "GET":
            self.assertEqual((host, req.get_method()), (migration.US, "POST"))
            eid = path.split("/")[3]
            self.assertEqual(path, f"/org/explorers/{eid}/reassign")
            self.assertEqual(org, self.explorers[host, eid]["organization_id"])
            self.assertEqual(json.loads(req.data), {"new_host": HOST})
            self.assertEqual(req.get_header("Content-type"), "application/json")
            self.moves.append(eid)
            if self.post_error:
                raise self.post_error
            if not self.never_connect:
                self.connect(eid)
                if self.change_after_move:
                    self.tasks[HOST, eid][0]["recur_frequency"] = "monthly"
            return Response(status=204)
        if path == "/org":
            return Response(self.org[host, org])
        if path == "/org/explorers":
            return Response([v for (h, _), v in self.explorers.items()
                             if h == host and v["organization_id"] == org])
        if path.startswith("/org/explorers/"):
            agent = self.explorers[host, path.split("/")[3]]
            self.assertEqual(org, agent["organization_id"])
            if host == HOST and self.connection_delay:
                self.connection_delay -= 1
                return Response({**agent, "initializing": 1})
            return Response(agent)
        if path == "/org/tasks":
            search = query["search"][0]
            eid = search.split("agent_id:")[1].split()[0]
            self.assertEqual(self.explorers[host, eid]["organization_id"], org)
            if "recur:false" in search:
                return Response([{"id": uid(99)}] if eid in self.busy else [])
            self.assertEqual(search, f"type:scan recur:true agent_id:{eid}")
            return Response(self.tasks[host, eid])
        self.fail(f"Unexpected API path: {path}")

    def invoke(self, *args, confirm=None, code=0):
        with patch.dict(os.environ, self.env, clear=True), patch("builtins.input", side_effect=confirm) as prompt:
            with redirect_stdout(self.output), redirect_stderr(self.output):
                status = migration.main(["--csv", str(self.csv), "--state-dir", str(self.state), *args])
            self.assertEqual(status, code, self.output.getvalue())
            if not confirm:
                prompt.assert_not_called()

    def test_approved_csv_pilot_then_batch_and_repeat(self):
        self.write_csv(range(1, 18), "\t")
        self.invoke()
        self.assertFalse(self.state.exists())
        self.assertFalse(self.moves)
        self.connection_delay = 1
        self.invoke("--apply", "--only", uid(1), confirm=[f"MOVE 1 TO {HOST}"])
        self.assertEqual(self.moves, [uid(1)])
        self.assertEqual(self.connection_delay, 0)
        self.invoke("--apply", confirm=[f"MOVE 16 TO {HOST}"])
        self.invoke("--apply")
        self.invoke("--verify", "--save-report")
        self.assertEqual(self.moves, [uid(i) for i in range(1, 18)])
        self.assertTrue(self.explorers[migration.US, uid(18)]["connected"])
        report = (self.state / f"{HOST}-verify.json").read_text()
        self.assertEqual([r["status"] for r in json.loads(report)["explorers"]], ["VERIFIED"] * 17)
        for secret in ("private-setting", "CT-test-", "DT000", "machine-"):
            self.assertNotIn(secret, report + self.output.getvalue())

    def consolidated(self):
        for number, division in ((1, "West"), (2, "East")):
            parent = uid(400 + number)
            self.org[HOST, parent] = {"id": parent, "name": f"Division {division}", "parent_id": migration.NIL}
            self.org[HOST, uid(100 + number)].update(name="1012", parent_id=parent)
        self.org[migration.US, uid(101)]["name"] = "1012"
        self.write_csv([1, 2], offline={2})

    def test_consolidation_selects_online_csv_rows_and_only_the_right_branch(self):
        self.consolidated()
        self.invoke("--target-parent", "Division West", "--apply", confirm=[f"MOVE 1 TO {HOST}"])
        self.assertEqual(self.moves, [uid(1)])
        self.assertFalse(any(org == uid(102) for _, _, _, org in self.calls))
        report = json.loads((self.state / f"{HOST}-{uid(401)}-apply.json").read_text())
        self.assertEqual(report["explorers"][0]["target_parent"], "Division West")
        self.assertEqual(report["explorers"][0]["organization"], "1012")
        self.invoke("--target-parent", "Division West", "--verify")
        self.invoke("--target-parent", "Division West", "--only", uid(2), code=2)

    def test_same_name_never_overrides_copied_organization_identity(self):
        self.consolidated()
        self.invoke("--apply", code=1)
        self.invoke("--target-parent", "Division East", "--apply", code=1)
        self.assertIn("different UUID", self.output.getvalue())
        self.org[HOST, uid(101)]["parent_id"] = uid(402)
        self.invoke("--target-parent", "Division West", "--apply", code=1)
        self.invoke("--target-parent", "Division East", "--apply", code=1)
        self.assertFalse(self.moves)

    def test_parent_is_rechecked_after_confirmation(self):
        self.consolidated()

        def rename(_):
            self.org[HOST, uid(401)]["name"] = "Renamed"
            return f"MOVE 1 TO {HOST}"

        self.invoke("--target-parent", "Division West", "--apply", confirm=rename, code=1)
        self.org[HOST, uid(401)]["name"] = "Division West"

        def reparent(_):
            self.org[HOST, uid(101)]["parent_id"] = uid(402)
            return f"MOVE 1 TO {HOST}"

        self.invoke("--target-parent", "Division West", "--apply", confirm=reparent, code=1)
        self.assertFalse(self.moves)

    def test_no_online_selection_never_contacts_either_console(self):
        self.write_csv([1, 2], offline={1, 2})
        self.invoke("--target-parent", "Division West", "--apply")
        self.assertFalse(self.calls)
        self.csv.write_text(f"organization_id,explorer_id\n{uid(101)},{uid(1)}\n")
        self.invoke("--target-parent", "Division West", "--apply", code=2)
        self.assertFalse(self.calls)

    def test_block_identity_and_schedule_conflicts_without_task_writes(self):
        self.write_csv(range(1, 10))
        self.explorers[HOST, uid(1)]["host_id"] = "different"
        self.explorers[HOST, uid(2)]["id"] = uid(1234)
        self.explorers[HOST, uid(3)]["site_id"] = uid(991)
        self.tasks[HOST, uid(4)].clear()
        self.tasks[HOST, uid(5)][0]["params"]["example-option"] = "changed"
        self.tasks[HOST, uid(6)][0]["status"] = "active"
        self.explorers[HOST, uid(7)]["connected"] = True
        self.explorers[migration.US, uid(8)]["connected"] = False
        self.busy.add(uid(9))
        self.invoke("--apply", code=1)
        self.assertFalse(self.moves)
        report = json.loads((self.state / f"{HOST}-apply.json").read_text())
        self.assertEqual([r["status"] for r in report["explorers"]], ["BLOCKED"] * 9)
        self.assertIn("params", report["explorers"][4]["reason"])

    def test_different_enrolment_or_organization_blocks_move(self):
        self.org[HOST, uid(101)]["download_token"] = "DT" + "B" * 28
        self.invoke("--apply", code=1)
        self.org[HOST, uid(101)]["id"] = uid(500)
        self.invoke("--apply", code=1)
        self.assertFalse(self.moves)
        self.assertNotIn("DTBBBB", self.output.getvalue())

    def test_only_an_approved_dedicated_host_and_unique_ids(self):
        for value in ("https://console.runzero.com", "http://dedicated.runzero.com",
                      "https://other.example", f"https://{HOST}@other.example", f"https://{HOST}/other"):
            with self.subTest(value=value), patch.dict(self.env, RZ_TARGET_URL=value):
                self.invoke("--apply", code=2)
        with patch.dict(self.env, RZ_SOURCE_URL="https://selfhosted.example"):
            self.invoke("--apply", code=2)
        self.invoke("--only", uid(2), code=2)
        self.write_csv([1, 1])
        self.invoke("--apply", code=2)
        self.assertFalse(self.calls)

    def test_rechecks_live_state_after_confirmation(self):
        self.invoke("--apply", confirm=["no"], code=1)

        def change(_):
            self.explorers[migration.US, uid(1)]["connected"] = False
            return f"MOVE 1 TO {HOST}"

        self.invoke("--apply", confirm=change, code=1)
        self.assertFalse(self.moves)

    def test_lost_response_does_not_trigger_second_reinstall(self):
        self.post_error = TimeoutError("response lost")
        self.invoke("--apply", confirm=[f"MOVE 1 TO {HOST}"], code=1)
        self.invoke("--apply", code=1)
        self.assertEqual(self.moves, [uid(1)])
        self.connect(uid(1))
        self.invoke("--verify")

    def test_accepted_is_not_verified_and_failure_stops_batch(self):
        self.write_csv([1, 2])
        self.never_connect = True
        self.explorers[migration.US, uid(1)].update(last_checkin=1700000000, last_log_upload=1700000060)
        with patch.object(migration.time, "monotonic", side_effect=[0, 301]):
            self.invoke("--apply", confirm=[f"MOVE 2 TO {HOST}"], code=1)
        self.assertEqual(self.moves, [uid(1)])
        report = json.loads((self.state / f"{HOST}-apply.json").read_text())
        first = report["explorers"][0]
        self.assertEqual(first["status"], "UNVERIFIED")
        self.assertIn("US: online", first["reason"])
        self.assertIn("Dedicated: offline", first["reason"])

        self.invoke("--apply", code=1)
        self.assertIn("unresolved", self.output.getvalue())
        self.assertEqual(self.moves, [uid(1)])
        self.explorers[HOST, uid(1)].update(connected=True, initializing=1700000120)
        self.invoke("--verify", "--only", uid(1), "--save-report", code=1)
        check = json.loads((self.state / f"{HOST}-verify.json").read_text())["explorers"][0]
        self.assertEqual(check["status"], "PENDING")
        self.assertIn("Dedicated: initialising", check["reason"])
        self.assertIn("last check-in 2023-11-14 22:13:20 UTC", check["reason"])
        self.assertIn("last log upload 2023-11-14 22:14:20 UTC", check["reason"])
        self.assertIn("Request recorded", check["reason"])

        self.connect(uid(1))
        self.explorers[HOST, uid(1)]["initializing"] = 0
        self.never_connect = False
        self.invoke("--apply", confirm=[f"MOVE 1 TO {HOST}"])
        self.assertEqual(self.moves, [uid(1), uid(2)])

    def test_tls_eof_retries_only_reads_and_certificate_errors_are_terminal(self):
        opener = Mock()
        api = migration.Console(migration.US, "CT-test-source", opener)
        item = migration.Explorer(uid(101), uid(1))
        eof = URLError(ssl.SSLEOFError("connection closed"))
        opener.open.side_effect = [eof, Response([])]
        with redirect_stderr(self.output):
            self.assertEqual(api.listing(item, "/org/tasks"), [])
        self.assertEqual(opener.open.call_count, 2)

        opener.open.reset_mock()
        opener.open.side_effect = URLError(ssl.SSLCertVerificationError("untrusted"))
        with self.assertRaisesRegex(migration.Problem, "SSLCertVerificationError"):
            api.listing(item, "/org/tasks")
        self.assertEqual(opener.open.call_count, 1)
        self.post_error = eof
        self.invoke("--apply", confirm=[f"MOVE 1 TO {HOST}"], code=1)
        self.assertEqual(self.moves, [uid(1)])

    def test_route_unavailable_fails_without_fallback(self):
        self.post_error = HTTPError("test", 404, "missing", {}, io.BytesIO())
        self.invoke("--apply", confirm=[f"MOVE 1 TO {HOST}"], code=1)
        self.assertEqual(self.moves, [uid(1)])
        self.assertIn("HTTP 404", self.output.getvalue())

    def test_schedule_drift_after_reconnection_stops_next_move(self):
        self.write_csv([1, 2])
        self.change_after_move = True
        self.invoke("--apply", confirm=[f"MOVE 2 TO {HOST}"], code=1)
        self.assertEqual(self.moves, [uid(1)])
        self.assertIn("recur_frequency", self.output.getvalue())
        self.assertTrue(self.explorers[HOST, uid(1)]["connected"])


if __name__ == "__main__":
    unittest.main()
