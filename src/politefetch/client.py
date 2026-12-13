"""politefetch: a polite, stdlib-only HTTP client for scrapers and data collectors.

Every request goes through `Http`, which gives:
  * per-host rate limiting (minimum interval between requests to the same host)
  * retries with exponential backoff + jitter on 429/5xx/timeouts, honouring Retry-After
  * a per-run request budget per host, so one broken source cannot hammer a server
  * an on-disk conditional-GET cache (ETag / Last-Modified)
  * a robots.txt check per host (cached)
  * a response size cap and gzip/deflate decompression
"""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
import zlib
from dataclasses import dataclass, field

USER_AGENT = "politefetch/0.1 (+https://github.com/gabel-lead/politefetch)"
DEFAULT_TIMEOUT = 40
RETRY_STATUSES = {408, 425, 429, 500, 502, 503, 504, 520, 521, 522, 524}


class FetchError(RuntimeError):
    def __init__(self, url: str, status: int | None, msg: str):
        super().__init__(f"{status or 'ERR'} {url}: {msg}")
        self.url = url
        self.status = status


class RobotsDisallowed(FetchError):
    pass


class BudgetExceeded(FetchError):
    pass


@dataclass
class Response:
    url: str
    status: int
    headers: dict
    body: bytes
    from_cache: bool = False

    def text(self, encoding: str | None = None) -> str:
        if encoding:
            return self.body.decode(encoding, errors="replace")
        ctype = self.headers.get("content-type", "")
        enc = "utf-8"
        if "charset=" in ctype:
            enc = ctype.split("charset=")[-1].split(";")[0].strip() or "utf-8"
        try:
            return self.body.decode(enc, errors="replace")
        except LookupError:
            return self.body.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.text())


@dataclass
class HostPolicy:
    min_interval: float = 1.0      # seconds between requests to this host
    budget: int = 400              # max requests per run to this host
    respect_robots: bool = True


@dataclass
class Http:
    cache_dir: str | None = None
    policies: dict = field(default_factory=dict)
    default_policy: HostPolicy = field(default_factory=HostPolicy)
    max_bytes: int = 80 * 1024 * 1024
    max_retries: int = 5
    offline: bool = False          # tests: never touch the network
    user_agent: str = USER_AGENT
    stats: dict = field(default_factory=dict)

    def __post_init__(self):
        self._lock = threading.Lock()
        self._last: dict[str, float] = {}
        self._count: dict[str, int] = {}
        self._robots: dict[str, urllib.robotparser.RobotFileParser | None] = {}
        if self.cache_dir:
            os.makedirs(self.cache_dir, exist_ok=True)

    # ------------------------------------------------------------------ utils
    def policy(self, host: str) -> HostPolicy:
        for key, pol in self.policies.items():
            if host == key or host.endswith("." + key):
                return pol
        return self.default_policy

    def _stat(self, host: str, key: str, n: int = 1):
        with self._lock:
            self.stats.setdefault(host, {}).setdefault(key, 0)
            self.stats[host][key] += n

    def _wait_turn(self, host: str):
        pol = self.policy(host)
        with self._lock:
            used = self._count.get(host, 0)
            if used >= pol.budget:
                raise BudgetExceeded(host, None, f"per-run budget {pol.budget} used")
            self._count[host] = used + 1
            now = time.monotonic()
            wait = self._last.get(host, 0) + pol.min_interval - now
            self._last[host] = max(now, self._last.get(host, 0) + pol.min_interval)
        if wait > 0:
            time.sleep(wait)

    def _cache_paths(self, key: str):
        h = hashlib.sha256(key.encode()).hexdigest()[:32]
        base = os.path.join(self.cache_dir, h)
        return base + ".body", base + ".meta.json"

    def robots_ok(self, url: str) -> bool:
        parts = urllib.parse.urlsplit(url)
        host = parts.netloc
        if not self.policy(host).respect_robots:
            return True
        if host not in self._robots:
            rp = urllib.robotparser.RobotFileParser()
            robots_url = f"{parts.scheme}://{host}/robots.txt"
            try:
                raw = self._raw("GET", robots_url, None, {}, timeout=15, check_robots=False,
                                retries=1)
                if raw.status >= 400:
                    rp = None  # no robots file -> allowed
                else:
                    rp.parse(raw.text().splitlines())
            except FetchError:
                rp = None  # unreachable robots -> treat as allowed, but logged
                self._stat(host, "robots_unreachable")
            self._robots[host] = rp
        rp = self._robots[host]
        return True if rp is None else rp.can_fetch(self.user_agent, url)

    # ------------------------------------------------------------------ core
    def _raw(self, method, url, data, headers, timeout=DEFAULT_TIMEOUT, check_robots=True,
             retries=None):
        if self.offline:
            raise FetchError(url, None, "offline mode")
        host = urllib.parse.urlsplit(url).netloc
        if check_robots and not self.robots_ok(url):
            self._stat(host, "robots_blocked")
            raise RobotsDisallowed(url, None, "disallowed by robots.txt")
        hdrs = {"User-Agent": self.user_agent, "Accept-Encoding": "gzip, deflate",
                "Accept": "*/*"}
        hdrs.update(headers or {})
        retries = self.max_retries if retries is None else retries
        attempt = 0
        while True:
            self._wait_turn(host)
            req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
            t0 = time.monotonic()
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    body = self._read_capped(resp, url)
                    status = resp.status
                    rh = {k.lower(): v for k, v in resp.headers.items()}
            except urllib.error.HTTPError as e:
                status = e.code
                rh = {k.lower(): v for k, v in (e.headers or {}).items()}
                try:
                    body = e.read()[:200000]
                except Exception:  # noqa: BLE001
                    body = b""
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                self._stat(host, "net_errors")
                if attempt < retries:
                    attempt += 1
                    self._backoff(attempt, None)
                    continue
                raise FetchError(url, None, f"network: {e}") from e
            self._stat(host, "requests")
            self._stat(host, "ms", int((time.monotonic() - t0) * 1000))
            body = _decompress(body, rh.get("content-encoding", ""))
            if status in RETRY_STATUSES and attempt < retries:
                attempt += 1
                self._stat(host, f"retry_{status}")
                self._backoff(attempt, rh.get("retry-after"))
                continue
            return Response(url, status, rh, body)

    def _read_capped(self, resp, url):
        buf = io.BytesIO()
        while True:
            chunk = resp.read(1 << 16)
            if not chunk:
                break
            buf.write(chunk)
            if buf.tell() > self.max_bytes:
                raise FetchError(url, resp.status, f"response larger than {self.max_bytes} bytes")
        return buf.getvalue()

    @staticmethod
    def _backoff(attempt: int, retry_after: str | None):
        if retry_after:
            try:
                time.sleep(min(float(retry_after), 120))
                return
            except ValueError:
                pass
        time.sleep(min(60, (2 ** attempt)) * random.uniform(0.5, 1.0))

    # ------------------------------------------------------------------ public
    def request(self, method: str, url: str, *, params: dict | None = None,
                json_body=None, form: dict | None = None, headers: dict | None = None,
                timeout: int = DEFAULT_TIMEOUT, use_cache: bool = False,
                ok=(200,)) -> Response:
        if params:
            sep = "&" if "?" in url else "?"
            url = url + sep + urllib.parse.urlencode(params, doseq=True)
        headers = dict(headers or {})
        data = None
        if json_body is not None:
            data = json.dumps(json_body).encode()
            headers.setdefault("Content-Type", "application/json")
            headers.setdefault("Accept", "application/json")
        elif form is not None:
            data = urllib.parse.urlencode(form, doseq=True).encode()
            headers.setdefault("Content-Type", "application/x-www-form-urlencoded")

        cache_body = cache_meta = None
        if use_cache and self.cache_dir and method == "GET":
            cache_body, cache_meta = self._cache_paths(url)
            if os.path.exists(cache_meta) and os.path.exists(cache_body):
                with open(cache_meta) as fh:
                    meta = json.load(fh)
                if meta.get("etag"):
                    headers["If-None-Match"] = meta["etag"]
                if meta.get("last_modified"):
                    headers["If-Modified-Since"] = meta["last_modified"]

        resp = self._raw(method, url, data, headers, timeout=timeout)
        host = urllib.parse.urlsplit(url).netloc
        if resp.status == 304 and cache_body:
            self._stat(host, "not_modified")
            with open(cache_body, "rb") as fh:
                return Response(url, 200, resp.headers, fh.read(), from_cache=True)
        if resp.status not in ok:
            snippet = resp.body[:300].decode("utf-8", "replace")
            raise FetchError(url, resp.status, snippet)
        if cache_body and (resp.headers.get("etag") or resp.headers.get("last-modified")):
            with open(cache_body, "wb") as fh:
                fh.write(resp.body)
            with open(cache_meta, "w") as fh:
                json.dump({"etag": resp.headers.get("etag"),
                           "last_modified": resp.headers.get("last-modified"),
                           "url": url}, fh)
        return resp

    def download(self, url: str, dest: str, max_bytes: int = 700 * 1024 * 1024,
                 timeout: int = 300) -> bool:
        """Stream a large file (bulk zip) to disk. Conditional on the stored
        ETag / Last-Modified, so an unchanged file costs one cheap request.
        Returns True when a new file was written, False when unchanged."""
        if self.offline:
            raise FetchError(url, None, "offline mode")
        host = urllib.parse.urlsplit(url).netloc
        if not self.robots_ok(url):
            raise RobotsDisallowed(url, None, "disallowed by robots.txt")
        meta_path = dest + ".meta.json"
        hdrs = {"User-Agent": self.user_agent, "Accept": "*/*"}
        if os.path.exists(dest) and os.path.exists(meta_path):
            with open(meta_path) as fh:
                meta = json.load(fh)
            if meta.get("etag"):
                hdrs["If-None-Match"] = meta["etag"]
            if meta.get("last_modified"):
                hdrs["If-Modified-Since"] = meta["last_modified"]
        attempt = 0
        while True:
            self._wait_turn(host)
            try:
                req = urllib.request.Request(url, headers=hdrs)
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    tmp = dest + ".part"
                    size = 0
                    with open(tmp, "wb") as out:
                        while True:
                            chunk = resp.read(1 << 20)
                            if not chunk:
                                break
                            size += len(chunk)
                            if size > max_bytes:
                                raise FetchError(url, resp.status, f"file larger than {max_bytes} bytes")
                            out.write(chunk)
                    os.replace(tmp, dest)
                    with open(meta_path, "w") as fh:
                        json.dump({"etag": resp.headers.get("ETag"),
                                   "last_modified": resp.headers.get("Last-Modified"),
                                   "bytes": size}, fh)
                    self._stat(host, "requests")
                    self._stat(host, "bytes", size)
                    return True
            except urllib.error.HTTPError as e:
                if e.code == 304:
                    self._stat(host, "not_modified")
                    return False
                if e.code in RETRY_STATUSES and attempt < self.max_retries:
                    attempt += 1
                    self._backoff(attempt, e.headers.get("Retry-After") if e.headers else None)
                    continue
                raise FetchError(url, e.code, "download failed") from e
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                if attempt < self.max_retries:
                    attempt += 1
                    self._backoff(attempt, None)
                    continue
                raise FetchError(url, None, f"network: {e}") from e

    def get(self, url, **kw) -> Response:
        return self.request("GET", url, **kw)

    def post(self, url, **kw) -> Response:
        return self.request("POST", url, **kw)

    def get_json(self, url, **kw):
        kw.setdefault("headers", {}).setdefault("Accept", "application/json")
        return self.get(url, **kw).json()


def _decompress(body: bytes, encoding: str) -> bytes:
    enc = (encoding or "").lower()
    try:
        if "gzip" in enc or body[:2] == b"\x1f\x8b":
            return gzip.decompress(body)
        if "deflate" in enc:
            try:
                return zlib.decompress(body)
            except zlib.error:
                return zlib.decompress(body, -zlib.MAX_WBITS)
    except (OSError, zlib.error, EOFError):
        return body
    return body


class FixtureHttp(Http):
    """Test double: serves recorded responses keyed by (method, url-prefix)."""

    def __init__(self, routes: dict):
        super().__init__(offline=True)
        self.routes = routes
        self.calls = []

    def download(self, url, dest, max_bytes=0, timeout=0):
        body = self.request("GET", url).body
        with open(dest, "wb") as fh:
            fh.write(body)
        return True

    def request(self, method, url, *, params=None, json_body=None, form=None, headers=None,
                timeout=DEFAULT_TIMEOUT, use_cache=False, ok=(200,)):
        if params:
            sep = "&" if "?" in url else "?"
            url = url + sep + urllib.parse.urlencode(params, doseq=True)
        self.calls.append((method, url, json_body, form))
        best = None
        for (m, prefix), payload in self.routes.items():
            if m == method and url.startswith(prefix):
                if best is None or len(prefix) > len(best[0]):
                    best = (prefix, payload)
        if best is None:
            raise FetchError(url, 404, "no fixture route")
        payload = best[1]
        if callable(payload):
            payload = payload(url, json_body, form)
        if isinstance(payload, (dict, list)):
            body = json.dumps(payload).encode()
        elif isinstance(payload, str):
            body = payload.encode()
        else:
            body = payload
        return Response(url, 200, {"content-type": "application/octet-stream"}, body)
