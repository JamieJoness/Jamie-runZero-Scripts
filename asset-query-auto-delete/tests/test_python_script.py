#!/usr/bin/env python3
"""Tests for asset_query_auto_delete.py.

Each test starts a local HTTP server with scripted responses, points the
script's settings at it and runs main(). All asset data is made up.

    python3 tests/test_python_script.py
"""

import contextlib
import importlib.util
import io
import json
import os
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(os.path.dirname(HERE), "asset_query_auto_delete.py")

TOKEN = "OTfixture0000000000000000000000000"
QUERY = "alive:f AND (custom_integration:Example-integration AND last_seen:>24hours AND hostnames:EXAMPLE-HOST)"
EXPORT = "/api/v1.0/export/org/assets.json"
DELETE = "/api/v1.0/org/assets/bulk/delete"


def aid(n):
    return "11111111-aaaa-4bbb-8ccc-%012d" % n


def row(n, ip="10.0.0.1", name="example-host"):
    return {"id": aid(n), "addresses": [ip], "names": [name]}


def page(rows, next_key=""):
    return (200, {"assets": rows, "next_key": next_key})


NO_CONTENT = (204, None)


def load_script():
    spec = importlib.util.spec_from_file_location("asset_query_auto_delete_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Fixture:
    """Scripted responses per (method, path). Each list is consumed in order
    and the last entry repeats. A key with start_key matches only pages that
    carry that start_key."""

    def __init__(self):
        self.routes = {}
        self.requests = []
        self.lock = threading.Lock()

    def add(self, method, path, responses, start_key=None):
        self.routes[(method, path, start_key)] = list(responses)

    def respond(self, handler, method):
        parsed = urllib.parse.urlsplit(handler.path)
        query = urllib.parse.parse_qs(parsed.query)
        length = int(handler.headers.get("Content-Length") or 0)
        body = handler.rfile.read(length) if length else b""
        with self.lock:
            self.requests.append({
                "method": method,
                "path": parsed.path,
                "query": query,
                "headers": dict(handler.headers),
                "body": json.loads(body) if body else None,
            })
            start_key = (query.get("start_key") or [None])[0]
            key = (method, parsed.path, start_key)
            if key not in self.routes:
                key = (method, parsed.path, None)
            queue = self.routes.get(key)
            if not queue:
                item = (404, {"error": "no fixture route"})
            elif len(queue) > 1:
                item = queue.pop(0)
            else:
                item = queue[0]

        if item == "drop":
            handler.close_connection = True
            handler.connection.close()
            return
        status, payload = item[0], item[1]
        headers = item[2] if len(item) > 2 else {}
        if isinstance(payload, (dict, list)):
            data = json.dumps(payload).encode()
        elif isinstance(payload, str):
            data = payload.encode()
        else:
            data = b""
        handler.send_response(status)
        for k, v in headers.items():
            handler.send_header(k, v)
        handler.send_header("Content-Length", str(len(data)))
        handler.end_headers()
        if data:
            handler.wfile.write(data)

    def of(self, method, path=None):
        return [r for r in self.requests if r["method"] == method and (path is None or r["path"] == path)]


class Base(unittest.TestCase):
    def setUp(self):
        self.fx = Fixture()
        fx = self.fx

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                fx.respond(self, "GET")

            def do_POST(self):
                fx.respond(self, "POST")

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = "http://127.0.0.1:%d" % self.server.server_address[1]

        self.mod = load_script()
        self.mod.CONSOLE_URL = self.base + "/some/path?x=1"
        self.mod.ORG_API_TOKEN = TOKEN
        self.mod.SEARCH_QUERY = QUERY
        self.mod.RETRY_BACKOFF = 0.01
        self.mod.RETRY_MAX_BACKOFF = 0.05
        self.mod.EXPORT_TIMEOUT = 5
        self.mod.DELETE_TIMEOUT = 5

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def run_script(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = self.mod.main()
        self.log = out.getvalue()
        self.assertNotIn(TOKEN, self.log, "the token must never be logged")
        return code

    def deleted_ids(self):
        ids = []
        for r in self.fx.of("POST", DELETE):
            ids.extend(r["body"]["asset_ids"])
        return ids


class Tests(Base):
    def test_happy_two_pages_dedupe_missing_id_similar_assets(self):
        p1 = [row(1, "10.0.0.1", "example-host-01"), row(2, "10.0.0.2", "example-host-02")]
        p2 = [row(2, "10.0.0.2", "example-host-02"), {"addresses": ["10.0.0.9"], "names": ["no-id"]},
              {"id": "  ", "names": ["blank-id"]}, "not-a-dict",
              row(3, "10.0.0.3", "example-host-03"), row(4, "10.0.0.30", "example-host-030")]
        self.fx.add("GET", EXPORT, [page(p1, aid(2))])
        self.fx.add("GET", EXPORT, [page(p2)], start_key=aid(2))
        self.fx.add("POST", DELETE, [NO_CONTENT])

        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.deleted_ids(), [aid(1), aid(2), aid(3), aid(4)])
        gets = self.fx.of("GET", EXPORT)
        self.assertEqual(len(gets), 2)
        first = gets[0]
        self.assertEqual(first["query"]["search"], [QUERY])
        self.assertEqual(first["query"]["fields"], ["id,addresses,names"])
        self.assertEqual(first["query"]["page_size"], ["1000"])
        self.assertNotIn("start_key", first["query"])
        self.assertEqual(gets[1]["query"]["start_key"], [aid(2)])
        self.assertEqual(first["headers"]["Authorization"], "Bearer " + TOKEN)
        post = self.fx.of("POST", DELETE)[0]
        self.assertEqual(post["headers"]["Content-Type"], "application/json")
        self.assertIn("4 asset(s) match the query", self.log)
        self.assertIn("skipped 3 export row(s) with no asset id", self.log)
        self.assertIn(aid(4) + "  10.0.0.30 example-host-030", self.log)
        self.assertIn("deleted 4 of 4 asset(s)", self.log)

    def test_console_url_path_is_dropped(self):
        self.fx.add("GET", EXPORT, [page([])])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.fx.of("GET")[0]["path"], EXPORT)

    def test_empty_result(self):
        self.fx.add("GET", EXPORT, [page([])])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("no assets match the query, nothing to delete", self.log)

    def test_empty_body_is_empty_result(self):
        self.fx.add("GET", EXPORT, [(200, "")])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.fx.of("POST"), [])

    def test_unpaged_list_response(self):
        self.fx.add("GET", EXPORT, [(200, [row(1), row(2)])])
        self.fx.add("POST", DELETE, [NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.deleted_ids(), [aid(1), aid(2)])

    def test_auth_failure(self):
        self.fx.add("GET", EXPORT, [(401, {"error": "unauthorized"})])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertEqual(len(self.fx.of("GET")), 1, "401 must not be retried")
        self.assertIn("status 401", self.log)
        self.assertIn("Organization API token", self.log)

    def test_bad_query(self):
        self.fx.add("GET", EXPORT, [(400, {"error": "invalid search query"})])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("rejected the search query", self.log)

    def test_page_fails_mid_walk_deletes_nothing(self):
        self.fx.add("GET", EXPORT, [page([row(1), row(2)], aid(2))])
        self.fx.add("GET", EXPORT, [(500, "boom")], start_key=aid(2))
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertEqual(len(self.fx.of("GET")), 1 + 1 + self.mod.MAX_RETRIES)
        self.assertIn("page 2", self.log)
        self.assertIn("status 500", self.log)

    def test_rate_limited_then_ok(self):
        self.fx.add("GET", EXPORT, [(429, "", {"Retry-After": "1"}), page([row(1), row(2)])])
        self.fx.add("POST", DELETE, [NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(len(self.fx.of("GET")), 2)
        self.assertIn("deleted 2 of 2 asset(s)", self.log)

    def test_connection_drop_on_export_is_retried(self):
        self.fx.add("GET", EXPORT, ["drop", page([row(1)])])
        self.fx.add("POST", DELETE, [NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.deleted_ids(), [aid(1)])

    def test_non_json_export(self):
        self.fx.add("GET", EXPORT, [(200, "<html>proxy error</html>")])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("was not JSON", self.log)

    def test_unexpected_shape(self):
        self.fx.add("GET", EXPORT, [(200, {"assets": "nope", "next_key": ""})])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("unexpected shape", self.log)

    def test_repeated_next_key_stops(self):
        self.fx.add("GET", EXPORT, [page([row(1)], aid(1))])
        self.fx.add("GET", EXPORT, [page([row(2)], aid(1))], start_key=aid(1))
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("same next_key twice", self.log)

    def test_max_pages(self):
        self.mod.MAX_PAGES = 2
        self.fx.add("GET", EXPORT, [page([row(1)], aid(1))])
        self.fx.add("GET", EXPORT, [page([row(2)], aid(2))], start_key=aid(1))
        self.fx.add("GET", EXPORT, [page([row(3)], aid(3))], start_key=aid(2))
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(len(self.fx.of("GET")), 2)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("MAX_PAGES", self.log)

    def test_over_limit_deletes_nothing(self):
        self.mod.MAX_DELETES = 1
        self.fx.add("GET", EXPORT, [page([row(1), row(2)])])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(self.fx.of("POST"), [])
        self.assertIn("more than MAX_DELETES (1)", self.log)

    def test_at_limit_deletes(self):
        self.mod.MAX_DELETES = 2
        self.fx.add("GET", EXPORT, [page([row(1), row(2)])])
        self.fx.add("POST", DELETE, [NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(self.deleted_ids(), [aid(1), aid(2)])

    def test_delete_500_not_retried(self):
        self.fx.add("GET", EXPORT, [page([row(1), row(2)])])
        self.fx.add("POST", DELETE, [(500, {"error": "removal failed"})])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(len(self.fx.of("POST")), 1, "a 500 delete may have applied, so it must not be retried")
        self.assertIn("deleted 0 of 2 asset(s)", self.log)
        self.assertIn("1 delete batch(es) failed after deleting 0 asset(s)", self.log)

    def test_delete_429_retried(self):
        self.fx.add("GET", EXPORT, [page([row(1)])])
        self.fx.add("POST", DELETE, [(429, ""), NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        self.assertEqual(len(self.fx.of("POST")), 2)

    def test_one_batch_fails_others_continue(self):
        self.mod.DELETE_BATCH_SIZE = 2
        self.mod.MAX_DELETES = 0
        self.fx.add("GET", EXPORT, [page([row(n) for n in range(1, 6)])])
        self.fx.add("POST", DELETE, [NO_CONTENT, (500, "x"), NO_CONTENT])
        self.assertEqual(self.run_script(), 1)
        self.assertEqual(len(self.fx.of("POST")), 3)
        self.assertIn("deleted 3 of 5 asset(s)", self.log)
        self.assertIn("batch 2", self.log)

    def test_batched_delete_1200(self):
        self.mod.MAX_DELETES = 0
        rows = [row(n, "10.1.%d.%d" % (n // 250, n % 250 + 1), "bulk-%04d" % n) for n in range(1, 1201)]
        self.fx.add("GET", EXPORT, [page(rows[:1000], aid(1000))])
        self.fx.add("GET", EXPORT, [page(rows[1000:])], start_key=aid(1000))
        self.fx.add("POST", DELETE, [NO_CONTENT])
        self.assertEqual(self.run_script(), 0)
        sizes = [len(r["body"]["asset_ids"]) for r in self.fx.of("POST", DELETE)]
        self.assertEqual(sizes, [500, 500, 200])
        self.assertEqual(self.deleted_ids(), [aid(n) for n in range(1, 1201)])
        self.assertIn("... and 1000 more", self.log)
        self.assertIn("deleted 1200 of 1200 asset(s)", self.log)

    def test_settings_refused_before_any_request(self):
        cases = [
            ("ORG_API_TOKEN", "", "ORG_API_TOKEN is not set"),
            ("SEARCH_QUERY", "   ", "SEARCH_QUERY is empty"),
            ("CONSOLE_URL", "console.runzero.com", "CONSOLE_URL must be a full address"),
            ("MAX_DELETES", -1, "MAX_DELETES must be"),
            ("MAX_DELETES", "10", "MAX_DELETES must be"),
            ("DELETE_BATCH_SIZE", 0, "DELETE_BATCH_SIZE must be"),
        ]
        for name, value, message in cases:
            with self.subTest(setting=name, value=value):
                self.mod = load_script()
                self.mod.CONSOLE_URL = self.base
                self.mod.ORG_API_TOKEN = TOKEN
                self.mod.SEARCH_QUERY = QUERY
                setattr(self.mod, name, value)
                self.assertEqual(self.run_script(), 1)
                self.assertIn(message, self.log)
        self.assertEqual(self.fx.requests, [])

    def test_unreachable_console(self):
        self.mod.CONSOLE_URL = "http://127.0.0.1:1"
        self.assertEqual(self.run_script(), 1)
        self.assertIn("connection error", self.log)

    def test_retry_after_http_date_and_cap(self):
        self.mod.RETRY_MAX_BACKOFF = 60.0
        self.assertEqual(self.mod.retry_wait(0, "5"), 5.0)
        self.assertEqual(self.mod.retry_wait(0, "999"), 60.0)
        self.assertEqual(self.mod.retry_wait(0, "Wed, 21 Oct 2015 07:28:00 GMT"), 0.0)
        self.assertEqual(self.mod.retry_wait(0, "garbage"), self.mod.RETRY_BACKOFF)


if __name__ == "__main__":
    unittest.main(verbosity=2)
