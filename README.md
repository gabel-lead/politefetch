# politefetch

A polite, dependency-free HTTP client for Python scrapers and data collectors that read public websites and open-data portals.

It wraps `urllib` and adds the things a well-behaved collector needs:

- **Per-host rate limiting**: a minimum interval between requests to the same host.
- **Retries** with exponential backoff and jitter on 429, 5xx and timeouts, honouring `Retry-After`.
- **Per-run budget per host**, so one broken source can't hammer a server.
- **robots.txt** checked and cached per host.
- **Conditional-GET cache** (ETag / Last-Modified) for pages and large bulk downloads.
- **Size cap** and gzip/deflate decompression.
- **`FixtureHttp`** test double that serves recorded responses, so scrapers can be tested offline.

Standard library only. Python 3.10+.

## Install

```bash
pip install git+https://github.com/gabel-lead/politefetch
```

## Usage

```python
from politefetch import Http, HostPolicy

http = Http(
    cache_dir=".cache",
    user_agent="my-collector/1.0 (+https://example.org/contact)",
    policies={"data.example.gov": HostPolicy(min_interval=2.0, budget=200)},
)

page = http.get("https://data.example.gov/notices", use_cache=True)
print(page.status, page.from_cache, page.text()[:200])

rows = http.get_json("https://data.example.gov/api/items", params={"page": 1})

# Streams a large file; returns False when the server says it hasn't changed.
changed = http.download("https://data.example.gov/bulk.zip", "bulk.zip")

print(http.stats)  # requests, retries, ms, not_modified ... per host
```

### Testing scrapers offline

```python
from politefetch import FixtureHttp

http = FixtureHttp({("GET", "https://data.example.gov/api/"): {"items": []}})
assert http.get_json("https://data.example.gov/api/items") == {"items": []}
```

## Errors

`FetchError` (with `.status`), and its subclasses `RobotsDisallowed` and `BudgetExceeded`.

## Development

```bash
pip install -e .
python -m unittest discover -s tests
```

Tests run against a local HTTP server, with no network access.

## Licence

MIT
