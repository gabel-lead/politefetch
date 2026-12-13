import gzip
import os
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from politefetch import BudgetExceeded, FetchError, FixtureHttp, HostPolicy, Http, RobotsDisallowed

STATE = {"flaky": 0}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body=b"", headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/robots.txt":
            return self._send(200, b"User-agent: *\nDisallow: /private\n")
        if self.path == "/hello":
            return self._send(200, b"hello", {"Content-Type": "text/plain; charset=utf-8"})
        if self.path == "/gz":
            return self._send(200, gzip.compress(b"zipped"), {"Content-Encoding": "gzip"})
        if self.path == "/flaky":
            STATE["flaky"] += 1
            if STATE["flaky"] < 3:
                return self._send(503, b"busy", {"Retry-After": "0"})
            return self._send(200, b"ok")
        if self.path == "/etag":
            if self.headers.get("If-None-Match") == '"v1"':
                return self._send(304)
            return self._send(200, b"cached body", {"ETag": '"v1"'})
        if self.path == "/json":
            return self._send(200, b'{"a": 1}', {"Content-Type": "application/json"})
        return self._send(404, b"nope")


class LocalServer(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()

    def http(self, **kw):
        kw.setdefault("default_policy", HostPolicy(min_interval=0))
        return Http(**kw)

    def test_get_text(self):
        self.assertEqual(self.http().get(self.base + "/hello").text(), "hello")

    def test_gzip(self):
        self.assertEqual(self.http().get(self.base + "/gz").body, b"zipped")

    def test_json(self):
        self.assertEqual(self.http().get_json(self.base + "/json"), {"a": 1})

    def test_robots_blocks(self):
        with self.assertRaises(RobotsDisallowed):
            self.http().get(self.base + "/private/x")

    def test_retry_then_ok(self):
        STATE["flaky"] = 0
        self.assertEqual(self.http().get(self.base + "/flaky").body, b"ok")
        self.assertEqual(STATE["flaky"], 3)

    def test_error_status(self):
        with self.assertRaises(FetchError) as cm:
            self.http().get(self.base + "/missing")
        self.assertEqual(cm.exception.status, 404)

    def test_budget(self):
        h = self.http(default_policy=HostPolicy(min_interval=0, budget=2))
        h.get(self.base + "/hello")  # robots.txt + this = 2
        with self.assertRaises(BudgetExceeded):
            h.get(self.base + "/hello")

    def test_rate_limit(self):
        h = self.http(default_policy=HostPolicy(min_interval=0.2))
        t0 = time.monotonic()
        for _ in range(3):
            h.get(self.base + "/hello")
        self.assertGreaterEqual(time.monotonic() - t0, 0.6)

    def test_conditional_cache(self):
        with tempfile.TemporaryDirectory() as d:
            h = self.http(cache_dir=d)
            first = h.get(self.base + "/etag", use_cache=True)
            second = h.get(self.base + "/etag", use_cache=True)
            self.assertFalse(first.from_cache)
            self.assertTrue(second.from_cache)
            self.assertEqual(second.body, b"cached body")

    def test_download(self):
        with tempfile.TemporaryDirectory() as d:
            dest = os.path.join(d, "f.txt")
            h = self.http()
            self.assertTrue(h.download(self.base + "/etag", dest))
            self.assertFalse(h.download(self.base + "/etag", dest))


class Fixtures(unittest.TestCase):
    def test_longest_prefix(self):
        h = FixtureHttp({("GET", "https://x.test/"): "root", ("GET", "https://x.test/a"): {"k": 1}})
        self.assertEqual(h.get("https://x.test/b").text(), "root")
        self.assertEqual(h.get_json("https://x.test/a?q=1"), {"k": 1})
        self.assertEqual(len(h.calls), 2)

    def test_offline(self):
        with self.assertRaises(FetchError):
            Http(offline=True).get("https://example.com/")


if __name__ == "__main__":
    unittest.main()
