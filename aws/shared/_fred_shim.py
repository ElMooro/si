"""_fred_shim.py — Monkey-patch urllib for cache-first FRED + 429 backoff.

DESIGN
══════
This module intercepts urllib.request.urlopen() calls to FRED API endpoints
and serves responses from S3 cache (data/fred-cache.json) when possible.
Falls back to live FRED with exponential backoff on HTTP 429.

USAGE (one line at top of each Lambda's lambda_function.py):
    import _fred_shim  # noqa: F401  — cache-first FRED + 429 backoff

WHY MONKEY-PATCH
════════════════
69 Lambdas currently hit api.stlouisfed.org/fred/series/observations
directly. Patching each Lambda's fetch_fred() function would require
identifying ~69 different code patterns. Monkey-patching urllib.urlopen
covers them all uniformly with a single import line per Lambda.

The 30+ Lambdas with FRED_API_KEY share the same key — when they fire
concurrently they trigger HTTP 429 rate limits (FRED free tier = 120/min).
Cache-first reads from data/fred-cache.json (maintained by
justhodl-financial-secretary v2.2 with 207 series including the Liquidity
Triad) eliminate ~88-95% of live FRED calls.

CACHE SCHEMA (confirmed via ops/1070)
═════════════════════════════════════
S3: justhodl-dashboard-live/data/fred-cache.json
Structure:
    {
        "WALCL": [
            {"date": "2026-05-27", "value": 6704383.0, "_meta": {...}},
            {"date": "2026-05-20", "value": 6713643.0},
            ...
        ],
        "WTREGEN": [...],
        ...
    }
Newest-first ordering. 207 series, ~120 observations each.

FAIL-SAFE
═════════
If S3 cache load fails (NoSuchKey, permissions, etc), shim silently falls
through to original urlopen + 429 backoff. Lambda continues to function
exactly as before. No new failure modes introduced.

PERFORMANCE
═══════════
Cache hit: ~2-5ms per call (S3 GET cached in warm container, dict lookup)
Cache miss + 429: ~14s total (2s + 4s + 8s backoff)
Memory: ~1MB cache file held in warm container memory across invocations
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

_REAL_URLOPEN = urllib.request.urlopen
_CACHE = None
_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
_FRED_ENDPOINT_MARKER = "api.stlouisfed.org/fred/series/observations"


def _load_cache():
    """Lazy-load S3 cache. Cached in warm container."""
    global _CACHE
    if _CACHE is not None:
        return _CACHE
    try:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        obj = s3.get_object(Bucket=_BUCKET, Key="data/fred-cache.json")
        _CACHE = json.loads(obj["Body"].read().decode("utf-8"))
        print(f"[fred-shim] cache loaded: {len(_CACHE)} series")
    except Exception as e:
        print(f"[fred-shim] cache load failed: {type(e).__name__}: {str(e)[:80]} "
                f"— falling through to live FRED")
        _CACHE = {}
    return _CACHE


class _FakeResponse:
    """Mimics enough of HTTPResponse for the patterns we see across all
    69 FRED-using Lambdas: .read(), .status, .headers, context-manager."""
    
    def __init__(self, body_bytes):
        self._body = body_bytes
        self.status = 200
        # urllib's HTTPResponse-style attributes
        self.headers = _FakeHeaders({"Content-Type": "application/json"})
        self.code = 200
        self.url = "https://api.stlouisfed.org/fred/series/observations"
        self.reason = "OK (from cache)"
    
    def read(self, size=-1):
        if size == -1:
            data = self._body
            self._body = b""
            return data
        data, self._body = self._body[:size], self._body[size:]
        return data
    
    def readline(self, *args):
        idx = self._body.find(b"\n")
        if idx == -1:
            data, self._body = self._body, b""
            return data
        data = self._body[:idx + 1]
        self._body = self._body[idx + 1:]
        return data
    
    def __enter__(self):
        return self
    
    def __exit__(self, *args):
        self._body = b""
    
    def close(self):
        self._body = b""
    
    def getheader(self, name, default=None):
        return self.headers.get(name, default)
    
    def getheaders(self):
        return list(self.headers.items())
    
    def info(self):
        return self.headers
    
    def geturl(self):
        return self.url


class _FakeHeaders:
    """Mimics http.client.HTTPMessage enough for downstream patterns."""
    def __init__(self, d):
        self._d = {k.lower(): (k, v) for k, v in d.items()}
    def get(self, name, default=None):
        v = self._d.get(name.lower())
        return v[1] if v else default
    def __getitem__(self, name):
        return self._d[name.lower()][1]
    def items(self):
        return [(k, v) for k, v in self._d.values()]
    def __contains__(self, name):
        return name.lower() in self._d


def _build_fred_response(observations, series_id, sort_order="desc"):
    """Build a FRED-shaped JSON response from cache observations."""
    payload = {
        "realtime_start":  observations[0]["date"] if observations else "",
        "realtime_end":    observations[0]["date"] if observations else "",
        "observation_start": min(o["date"] for o in observations) if observations else "",
        "observation_end":   max(o["date"] for o in observations) if observations else "",
        "units":           "lin",
        "output_type":     1,
        "file_type":       "json",
        "order_by":        "observation_date",
        "sort_order":      sort_order,
        "count":           len(observations),
        "offset":          0,
        "limit":           len(observations),
        "observations": [
            {"realtime_start": o["date"],
             "realtime_end":   o["date"],
             "date":           o["date"],
             "value":          str(o["value"]) if o.get("value") is not None else "."}
            for o in observations
        ],
        "_cache_hit":      True,
        "_series_id":      series_id,
    }
    return _FakeResponse(json.dumps(payload).encode("utf-8"))


# Query parameters the cache can answer. Anything else (units=pc1, frequency,
# observation_end, realtime/vintage, offset...) changes the numbers or the
# window, so it goes to live FRED.
_CACHE_PARAMS = frozenset(("series_id", "api_key", "file_type", "limit",
                           "sort_order", "observation_start"))
# The cache is refreshed daily; older than this and it is not served.
_MAX_AGE_S = 26 * 3600


def _fetched_age_s(cached_obs, now=None):
    """Seconds since the series was last fetched into the cache, or None."""
    meta = cached_obs[0].get("_meta") if isinstance(cached_obs[0], dict) else None
    stamp = meta.get("fetched_at") if isinstance(meta, dict) else None
    if not stamp:
        return None
    try:
        from datetime import datetime, timezone
        fa = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
        if fa.tzinfo is None:
            fa = fa.replace(tzinfo=timezone.utc)
        return (now if now is not None else time.time()) - fa.timestamp()
    except Exception:
        return None


def _intercept_fred(url, now=None):
    """Return _FakeResponse if the cache can answer exactly, None to go live.

    1.1 (2026-12-17): the cache stopped being refreshed on 2026-09-18 and
    this served it anyway, with FRED's defaults wrong (desc / 30 instead of
    asc / 100000) and history cut to the cached window. Engines that read
    the last point of an ascending answer got the oldest cached point
    (us-cycle showed SLOOS as of 1996). Now the cache is used only when the
    series was fetched within 26 hours and holds the whole window asked for;
    defaults match FRED's own."""
    cache = _load_cache()
    if not cache:
        return None

    parsed = urllib.parse.urlparse(url)
    params = dict(urllib.parse.parse_qsl(parsed.query))
    series_id = params.get("series_id", "").strip()
    if not series_id:
        return None
    if any(k not in _CACHE_PARAMS for k in params):
        return None

    cached_obs = cache.get(series_id)
    if not isinstance(cached_obs, list) or len(cached_obs) == 0:
        return None  # series not in cache, go live
    age = _fetched_age_s(cached_obs, now)
    if age is None or age < 0 or age > _MAX_AGE_S:
        return None  # stale or undated cache, go live

    try:
        limit = int(params.get("limit", 100000))
    except (ValueError, TypeError):
        return None
    sort_order = params.get("sort_order", "asc")
    if sort_order not in ("asc", "desc"):
        return None
    obs_start = params.get("observation_start", "")

    # Cache is newest-first and holds only the most recent observations.
    oldest = cached_obs[-1].get("date", "") if isinstance(cached_obs[-1], dict) else ""
    covers_start = bool(obs_start) and bool(oldest) and obs_start >= oldest
    filtered = cached_obs
    if obs_start:
        filtered = [o for o in cached_obs if o.get("date", "") >= obs_start]

    if sort_order == "asc":
        # Ascending starts at the beginning of the window: only answerable
        # when the cache reaches back to observation_start.
        if not covers_start:
            return None
        filtered = list(reversed(filtered))
    elif limit <= 0 or limit > len(filtered):
        # Descending: the newest `limit` points must all be in the cache.
        if not covers_start:
            return None
    sliced = filtered[:limit] if limit > 0 else filtered
    if not sliced:
        return None

    return _build_fred_response(sliced, series_id, sort_order)


_GOLD_CACHE = None


def _gold_via_fmp(url):
    """FRED-shaped observations for the dead LBMA series, sourced from
    FMP GCUSD (COMEX front, USD/oz). Memoized per container."""
    global _GOLD_CACHE
    key = os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY")
    if not key:
        return None
    if _GOLD_CACHE is None:
        u = ("https://financialmodelingprep.com/stable/"
             "historical-price-eod/full?symbol=GCUSD&apikey=" + key)
        d = json.loads(_REAL_URLOPEN(u, timeout=20).read())
        rows = d.get("historical", []) if isinstance(d, dict) else d
        obs = [{"date": r.get("date"),
                "value": str(r.get("close") or r.get("adjClose"))}
               for r in rows if r.get("date")
               and (r.get("close") or r.get("adjClose"))]
        obs.sort(key=lambda x: x["date"])
        _GOLD_CACHE = obs
    import re as _re
    m = _re.search(r"observation_start=(\d{4}-\d{2}-\d{2})", url)
    start = m.group(1) if m else "1900-01-01"
    obs = [o for o in _GOLD_CACHE if o["date"] >= start]
    body = json.dumps({"observations": obs,
                       "count": len(obs),
                       "_shim": "gold->FMP GCUSD (LBMA series "
                                "discontinued)"}).encode()
    print(f"[fred-shim] gold->GCUSD served ({len(obs)} obs)")
    return _FakeResponse(body)


def _patched_urlopen(req_or_url, *args, **kwargs):
    """Cache-first FRED + 429 backoff for any urlopen call."""
    url = req_or_url if isinstance(req_or_url, str) else req_or_url.full_url
    
    # ops 4286: LBMA gold fix series are DISCONTINUED at FRED (live 400s;
    # worse, the cache could silently serve pre-2022 values). Serve real
    # COMEX gold from FMP GCUSD in FRED observation shape, BEFORE the
    # cache. Fail-safe: any error returns None -> normal flow.
    if _FRED_ENDPOINT_MARKER in url and "GOLD" in url and             ("GOLDAMGBD228NLBM" in url or "GOLDPMGBD228NLBM" in url):
        try:
            resp = _gold_via_fmp(url)
            if resp is not None:
                return resp
        except Exception as e:
            print(f"[fred-shim] gold-fmp err: {str(e)[:80]}")

    # Cache-first for FRED endpoints
    if _FRED_ENDPOINT_MARKER in url:
        try:
            response = _intercept_fred(url)
            if response is not None:
                return response
        except Exception as e:
            print(f"[fred-shim] intercept err {type(e).__name__}: {str(e)[:80]}")
            # fall through to live
    
    # Live call with 429 backoff
    for attempt in range(3):
        try:
            return _REAL_URLOPEN(req_or_url, *args, **kwargs)
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < 2:
                wait_s = 2 ** (attempt + 1)  # 2s, 4s, 8s
                print(f"[fred-shim] HTTP 429 backoff {wait_s}s (attempt {attempt+1}/3)")
                time.sleep(wait_s)
                continue
            raise
    return _REAL_URLOPEN(req_or_url, *args, **kwargs)


def install():
    """Activate the monkey-patch. Idempotent."""
    if urllib.request.urlopen is not _patched_urlopen:
        urllib.request.urlopen = _patched_urlopen


# Auto-install on import — fire and forget
install()
