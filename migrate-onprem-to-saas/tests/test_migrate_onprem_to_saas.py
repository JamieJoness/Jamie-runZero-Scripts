"""Offline checks for the self-hosted to SaaS migration."""

import gzip
import io
import json
import os
import sys
import tempfile
import time
import unittest
import uuid
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import migrate_onprem_to_saas as migration


def key(number):
    return str(uuid.UUID(int=number))


def jsonl(records):
    return b"".join(json.dumps(r).encode() + b"\n" for r in records)


def response(obj):
    data = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
    result = io.BytesIO(data)
    result.status = 200
    result.headers = {"Content-Length": str(len(data))}
    return result


def task(n, kind="scan", **fields):
    return dict({"id": key(n), "site_id": key(3), "name": f"Task {n}",
                 "status": "processed", "created_at": n, "type": kind, "source_id": 1,
                 "recur": False}, **fields)


class MigrationTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.state = Path(folder.name) / "state"
        self.env = {
            "RZ_SOURCE_URL": "https://prem.example.test",
            "RZ_TARGET_URL": "https://console-eu.runzero.com/api/v1.0/",
            "RZ_SOURCE_ORG_TOKEN": "OT-source",
            "RZ_TARGET_ORG_TOKEN": "OT-target",
        }
        self.live = ["--apply", "--confirm-target", key(2)]
        self.calls = []
        self.uploads = []
        self.source_tasks = [task(11, "connector", source_id=-1, custom_integration_id=key(5)), task(10)]
        self.target_tasks = []
        self.statuses = ["processing", "processed"]
        self.source_assets = [{"id": key(7), "site_id": key(3), "addresses": ["192.0.2.1"],
                               "tags": {"location": "HQ"}, "comments": "example", "criticality": "high"}]
        self.target_assets = [{"id": key(8), "site_id": key(4), "addresses": ["192.0.2.1"],
                               "tags": {"existing": ""}}]
        self.lose_response = False
        self.drop_comment = False
        self.pause_failure = False
        self.archive_data = None
        self.storage_host = "prem.example.test"
        self.output = io.StringIO()
        self.accounts = {}
        self.target_orgs = [{"name": "Main", "id": key(2), "client_id": key(20)}]
        self.source_orgs = [{"name": "Main", "id": key(1), "client_id": key(19)}]
        self.explorers = [{"id": key(62), "name": "West", "connected": True, "site_id": key(4)}]
        network = patch("urllib.request.OpenerDirector.open", side_effect=self.serve)
        network.start()
        self.addCleanup(network.stop)
        sleep = patch("migrate_onprem_to_saas.time.sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def invoke(self, *args, code=0):
        with patch.dict(os.environ, self.env, clear=True), redirect_stdout(self.output), redirect_stderr(self.output):
            actual = migration.main(["--state-dir", str(self.state), *args])
        self.assertEqual(actual, code, self.output.getvalue())

    def serve(self, request, timeout):
        url = urlsplit(request.full_url)
        self.assertEqual(url.scheme, "https")
        self.assertIn(url.hostname, ("prem.example.test", "console-eu.runzero.com"))
        source = url.hostname == "prem.example.test"
        method = request.get_method()
        path = url.path.removeprefix("/api/v1.0")
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        if source:
            self.assertEqual(method, "GET")
        self.calls.append((source, method, path))
        if path.startswith("/storage/"):
            self.assertIsNone(request.get_header("Authorization"))
            self.assertNotIn("_oid", query)
            if self.archive_data is not None:
                return response(self.archive_data)
            custom = path.endswith(key(11))
            return response(gzip.compress(jsonl([
                {"type": "config", "params": {"credentials": "not-portable", "snmp-comms": "omit"}},
                {"type": "result", "probe": "custom" if custom else "example", "info": {"id": "asset"}},
            ])))

        account = "RZ_SOURCE_ACCOUNT_TOKEN" in self.env
        token = ("CT" if account else "OT") + ("-source" if source else "-target")
        self.assertEqual(request.get_header("Authorization"), f"Bearer {token}")
        orgs = self.source_orgs if source else self.target_orgs
        items = self.source_tasks if source else self.target_tasks
        if path.startswith("/account/"):
            if path == "/account/orgs":
                if method == "PUT":
                    body = json.loads(request.data)
                    self.target_orgs.append(dict(body, id=key(51), client_id=key(20)))
                    return response(self.target_orgs[-1])
                return response(orgs)
            if method == "POST" and path in ("/account/tasks/templates", "/account/custom-integrations"):
                body = json.loads(request.data)
                saved = dict(body, id=key(66 if path.endswith("templates") else 67))
                self.accounts[False, path] = [saved]
                return response(saved)
            self.assertEqual(method, "GET", "Access reconciliation must never write")
            return response(self.accounts.get((source, path), []))
        if account:
            self.assertIn(query.get("_oid"), [o["id"] for o in orgs])
        if path == "/org":
            self.assertEqual(method, "GET")
            return response(next(o for o in orgs if o["id"] == query.get("_oid", orgs[0]["id"])))
        if path == "/org/sites":
            self.assertEqual(method, "GET")
            org_id = query.get("_oid")
            site_id = key(53 if source else 54) if org_id in (key(50), key(51)) else key(3 if source else 4)
            return response([{"id": site_id, "name": "Primary"}])
        if path == "/org/custom-integrations":
            return response([{"name": "Example", "id": key(5 if source else 6)}])
        if path == "/org/explorers":
            if source:
                return response([{"id": key(55), "name": "West", "site_id": key(3)}])
            return response(self.explorers)
        if path == "/export/org/tasks.jsonl":
            fields = query["fields"].split(",")
            return response(jsonl([{k: v for k, v in t.items() if k in fields} for t in items]))
        if path == "/export/org/assets.jsonl":
            if not source:
                self.assertFalse(any(t["type"] == "import" and t["status"] != "processed" for t in items))
            return response(jsonl(self.source_assets if source else self.target_assets))
        if path.startswith("/org/tasks/"):
            tid = path.split("/")[3]
            entry = next(t for t in items if t["id"] == tid)
            if path.endswith("/data"):
                self.assertTrue(source)
                location = f"https://{self.storage_host}/storage/{tid}?signature=private"
                raise HTTPError(request.full_url, 303, "See other", {"Location": location}, io.BytesIO())
            if method == "PATCH":
                self.assertEqual(json.loads(request.data), {"status": "paused"})
                if self.pause_failure:
                    raise HTTPError(request.full_url, 403, "Forbidden", {}, io.BytesIO())
                entry["status"] = "paused"
            elif not source and entry["type"] == "import":
                entry["status"] = self.statuses.pop(0) if self.statuses else "processed"
            return response(entry)
        if method == "PUT" and path == f"/org/sites/{key(4)}/import":
            archive = request.data.read()
            self.assertEqual(int(request.get_header("Content-length")), len(archive))
            self.uploads.append((query["name"], [json.loads(r) for r in gzip.decompress(archive).splitlines()]))
            new = task(100 + len(items), "import", description=query["description"], status="new", site_id=key(4))
            items.append(new)
            if self.lose_response:
                raise TimeoutError("upload returned no response")
            return response(new)
        if method == "PUT" and path == f"/org/sites/{key(4)}/scan":
            options = json.loads(request.data)
            self.assertTrue(all(isinstance(v, str) for v in options.values()))
            self.assertEqual(options["explorer"], key(62))
            self.assertGreater(int(options["scan-start"]), time.time() + 3600)
            self.assertNotIn("snmp-comms", options)
            new = task(70, name=options["scan-name"], site_id=key(4), recur=True, status="active",
                       description=options["scan-description"], recur_frequency=options["scan-frequency"],
                       start_time=int(options["scan-start"]), agent_id=options["explorer"])
            self.target_tasks.append(new)
            return response(new)
        if method == "PATCH" and path.startswith("/org/assets/"):
            asset = next(a for a in self.target_assets if a["id"] == path.split("/")[3])
            body = json.loads(request.data)
            if "tags" in body:
                self.assertEqual(body["tags"], "location=HQ")
                asset["tags"]["location"] = "HQ"
            elif "comments" in body and self.drop_comment:
                return response({**asset, **body})
            else:
                asset.update(body)
            return response(asset)
        self.fail(f"Unexpected {method} {path}")

    def test_preview_and_confirmation_do_not_write(self):
        self.invoke()
        self.assertFalse(self.state.exists())
        self.assertFalse(any(p.endswith("/data") for _, _, p in self.calls))
        self.invoke("--check-downloads", "--max-imports", "1")
        self.assertTrue(any(p.endswith("/data") for _, _, p in self.calls))
        self.invoke("--apply", "--confirm-target", key(1), code=1)
        self.assertFalse(self.state.exists())
        self.assertTrue(all(m == "GET" for _, m, _ in self.calls))

    def test_history_is_ordered_restamped_and_resumable(self):
        self.invoke(*self.live, "--max-imports", "1")
        self.assertFalse(any("/assets" in p for _, _, p in self.calls))
        self.invoke(*self.live)
        self.assertEqual([name for name, _ in self.uploads], ["Task 10", "Task 11"])
        custom = self.uploads[1][1]
        self.assertEqual(custom[0]["params"]["custom-integration-id"], key(6))
        self.assertEqual(custom[1]["info"]["_custom-integration-id"], key(6))
        self.assertNotIn("not-portable", repr(self.uploads))
        self.assertEqual(self.target_assets[0]["tags"], {"existing": "", "location": "HQ"})
        self.assertEqual(self.target_assets[0]["comments"], "example")
        self.assertEqual(self.target_assets[0]["criticality"], "high")
        self.calls.clear()
        self.invoke(*self.live)
        self.invoke(*self.live, "--metadata-only")
        self.assertTrue(all(m == "GET" for _, m, _ in self.calls))
        self.assertEqual(len(self.uploads), 2)
        self.assertNotIn("signature", (self.state / "copy.json").read_text())

    def test_ambiguous_upload_is_not_retried_and_reconciles_by_marker(self):
        self.lose_response = True
        self.invoke(*self.live, code=1)
        self.assertEqual(len(self.uploads), 1)
        self.assertFalse(any("/assets" in p for _, _, p in self.calls))
        submitted = self.target_tasks.pop()
        self.invoke(*self.live, code=1)
        self.assertEqual(len(self.uploads), 1)
        self.target_tasks.append(submitted)
        self.lose_response = False
        self.invoke(*self.live)
        self.assertEqual([name for name, _ in self.uploads], ["Task 10", "Task 11"])

    def test_failed_processing_blocks_metadata(self):
        self.statuses = ["error"]
        self.invoke(*self.live, code=1)
        self.assertFalse(any("/assets" in p for _, _, p in self.calls))
        self.assertEqual(len(self.uploads), 1)
        self.assertIn("status 'error'", self.output.getvalue())

    def test_truncated_or_conflicting_archive_stops_before_upload(self):
        truncated = gzip.compress(jsonl([{"type": "config"}]))[:-5]
        for data in (truncated, b"<html>sign in</html>", jsonl([
            {"type": "config", "params": {"custom-integration-id": key(5)}},
            {"type": "result", "probe": "custom", "info": {"_custom-integration-id": key(6)}},
        ])):
            self.archive_data = data
            self.invoke(*self.live, code=1)
            self.assertFalse(self.uploads)

    def test_explicit_omission_allows_newer_data_without_reordering_on_resume(self):
        self.invoke(*self.live, "--exclude-task", key(10))
        self.invoke(*self.live)
        self.assertEqual([name for name, _ in self.uploads], ["Task 11"])
        report = json.loads((self.state / "copy.json").read_text())
        self.assertEqual(report["organisations"][key(1)]["counts"]["excluded_archives"], 1)
        self.invoke(*self.live, "--exclude-task", key(11), code=1)

    def test_readback_detects_lost_metadata_and_repairs_without_reimport(self):
        self.drop_comment = True
        self.invoke(*self.live, code=1)
        self.assertIn("metadata not verified", self.output.getvalue())
        self.drop_comment = False
        self.calls.clear()
        self.invoke(*self.live, "--metadata-only")
        writes = [p for _, method, p in self.calls if method != "GET"]
        self.assertEqual(writes, [f"/org/assets/{key(8)}/comments"])
        report = json.loads((self.state / "metadata.json").read_text())
        self.assertEqual(report["counts"]["assets_verified"], 1)

    def test_download_origin_and_scope_guards(self):
        self.storage_host = "unknown.example.test"
        self.invoke(*self.live, code=1)
        self.assertFalse(self.uploads)
        self.assertNotIn("signature", self.output.getvalue())
        self.env["RZ_TARGET_URL"] = "https://prem.example.test"
        self.calls.clear()
        self.invoke(*self.live, code=2)
        self.assertFalse(self.calls)

    def test_export_and_legacy_fallback_include_boundary_ties(self):
        self.source_tasks = [task(i) for i in range(100, 1105)]
        self.invoke("--save-report")
        report = json.loads((self.state / "copy-preview.json").read_text())
        self.assertEqual(report["counts"]["archives_to_upload"], 1005)
        api = Mock()
        api.export.side_effect = migration.Problem("older console", 404)
        newest = list(reversed(self.source_tasks))
        newest[1000]["created_at"] = newest[999]["created_at"]
        api.listing.side_effect = [newest[:1000], newest[999:]]
        self.assertEqual(len(migration.tasks(api)), 1005)
        api.listing.assert_called_with("/org/tasks", search="created_at:<=105")
        api.listing.side_effect = [newest[:1000], newest[:1000]]
        with self.assertRaisesRegex(migration.Problem, "pagination stalled"):
            migration.tasks(api)

    def test_ambiguous_or_cross_site_metadata_is_not_applied(self):
        self.source_tasks = []
        self.source_assets.append(dict(self.source_assets[0], id=key(99), tags={}, comments="", criticality="unset"))
        self.invoke(*self.live)
        self.assertNotIn("comments", self.target_assets[0])
        self.source_assets.pop()
        self.target_assets[0]["site_id"] = key(29)
        self.invoke(*self.live)
        self.assertNotIn("comments", self.target_assets[0])
        self.target_assets[0]["site_id"] = key(4)
        self.target_assets.append(dict(self.target_assets[0], id=key(30)))
        self.invoke(*self.live)
        self.assertFalse(any(m == "PATCH" for _, m, _ in self.calls))

    def test_multi_org_remaps_restricted_definitions_and_only_reports_users(self):
        self.env.pop("RZ_SOURCE_ORG_TOKEN")
        self.env.pop("RZ_TARGET_ORG_TOKEN")
        self.env.update(RZ_SOURCE_ACCOUNT_TOKEN="CT-source", RZ_TARGET_ACCOUNT_TOKEN="CT-target")
        self.source_orgs.insert(0, {"name": "Child", "id": key(50), "parent_id": key(1), "client_id": key(19)})
        self.source_tasks = []
        self.source_assets = []
        self.accounts[True, "/account/users"] = [
            {"email": "admin@example.test", "client_admin": True, "password": "do-not-copy",
             "org_roles": [{"organization_id": key(50), "role_name": "user"}]}
        ]
        self.accounts[True, "/account/tasks/templates"] = [{
            "id": key(60), "organization_id": key(1), "name": "Restricted", "global": False,
            "acl": {key(50): "user"}, "params": {"scan-tags": "HQ", "credentials": "do-not-copy"},
        }]
        self.accounts[True, "/account/custom-integrations"] = [{
            "id": key(61), "name": "Integration", "global": False, "organizationIds": [key(50)],
        }]
        self.invoke("--all-orgs", "--apply", "--confirm-target", key(20))
        self.assertEqual(self.target_orgs[-1]["parent_id"], key(2))
        template = self.accounts[False, "/account/tasks/templates"][0]
        self.assertFalse(template["global"])
        self.assertEqual(template["acl"], {key(51): "user"})
        self.assertNotIn("credentials", template["params"])
        self.assertEqual(self.accounts[False, "/account/custom-integrations"][0]["organizationIds"], [key(51)])
        report = (self.state / "copy.json").read_text()
        self.assertNotIn("do-not-copy", report)
        user = json.loads(report)["access"]["users"]["admin@example.test"]
        self.assertEqual(user["expected"]["org_roles"], {key(51): "user"})
        self.assertIsNone(user["current"])
        with self.assertRaises(migration.Problem):
            migration.translated_permissions(template, {}, True)

    def test_global_definitions_are_limited_in_a_shared_destination(self):
        source, target = Mock(), Mock()
        source.listing.return_value = [{"id": key(1), "name": "Example", "global": True}]
        target.listing.return_value = []
        target.write.side_effect = lambda method, path, body: dict(body, id=key(2))
        report = migration.Report("copy", False, {"unrelated_target_orgs": [key(88)]})
        report.mappings["organisations"] = {key(3): key(4)}
        with redirect_stdout(self.output):
            mapping = migration.definitions(source, target, False, True, report)
        self.assertEqual(mapping, {key(1): key(2)})
        self.assertEqual(target.write.call_args.args[2]["organizationIds"], [key(4)])
        self.assertFalse(target.write.call_args.args[2]["global"])

    def test_schedule_staging_is_separate_paused_and_recoverable(self):
        scheduled = task(33, status="active", recur=True, recur_frequency="weekly",
                         recur_next=int(time.time()) + 7200, agent_id=key(55), agent_name="West",
                         params={"targets": "192.0.2.1", "probes": "example", "snmp-comms": "[redacted]"})
        self.source_tasks = [scheduled, task(34, "connector", status="active", recur=True, source_id=4)]
        self.invoke("--stage-schedules")
        self.assertTrue(all(m == "GET" for _, m, _ in self.calls))
        self.pause_failure = True
        self.invoke(*self.live, "--stage-schedules", code=1)
        self.assertIn("URGENT", self.output.getvalue())
        self.pause_failure = False
        self.source_tasks.remove(scheduled)
        self.invoke(*self.live, code=1)
        self.invoke(*self.live, "--stage-schedules")
        self.source_tasks.insert(0, scheduled)
        self.invoke(*self.live, "--stage-schedules")
        self.assertEqual([m for _, m, _ in self.calls if m != "GET"], ["PUT", "PATCH", "PATCH"])
        self.assertEqual(self.target_tasks[0]["status"], "paused")
        self.assertFalse(self.uploads)
        self.assertFalse(any("/assets" in p for _, _, p in self.calls))
        report = json.loads((self.state / "schedules.json").read_text())
        self.assertIn("manually", report["schedules"][1]["action"])
        for invalid in ({"recur_next": 1}, {"agent_name": "Missing"}, {"template_id": key(77)}):
            with self.assertRaises(migration.Problem):
                migration.stage_options({**scheduled, **invalid}, key(4), self.explorers, {}, key(1))


if __name__ == "__main__":
    unittest.main()
