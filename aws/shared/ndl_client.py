"""ndl_client - one Nasdaq Data Link client (key, one spaced request, bulk export) for the Retail Trading Activity Tracker.

Moved unchanged out of sharadar_bank on Dec 24 2026, when Sharadar's data moved to Sharadar's own service (sharadar_api).
Key: Parameter Store /justhodl/nasdaq-datalink/api-key (never printed, never in a doc). Every request goes through
ndl_limit (spacing, daily cap, one engine at a time; a 429 stops every caller for six hours)."""
from __future__ import annotations

import csv
import io
import json
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

API = "https://data.nasdaq.com/api/v3/datatables/NDAQ/"
PARAM = "/justhodl/nasdaq-datalink/api-key"
UA = {"User-Agent": "justhodl-retail-bank/1.0 (personal research)"}
_KEY = {}


def key():
    """Parameter Store only (an environment copy can go stale when Khalid replaces the key)."""
    if "v" not in _KEY:
        try:
            import boto3
            _KEY["v"] = boto3.client("ssm", region_name="us-east-1").get_parameter(
                Name=PARAM, WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception:  # noqa: BLE001
            _KEY["v"] = ""
    return _KEY["v"]


CALLER = {"v": "rtat"}   # the name picks the caller's daily cap in ndl_limit


def _get(url, timeout=60, tries=4):
    """One Nasdaq Data Link request through ndl_limit (spacing, daily cap, one engine at a time). A 429 is never
    retried: it records a stop for every caller (Nasdaq locked the account on Dec 15-16 2026 after a burst)."""
    import ndl_limit as NL
    last = None
    for i in range(tries):
        NL.acquire(CALLER["v"])
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as h:
                return h.status, h.read()
        except urllib.error.HTTPError as e:
            body = e.read()
            if e.code == 429:
                NL.stop429(CALLER["v"], body[:160].decode("utf-8", "replace"))
                return e.code, body
            if e.code in (500, 502, 503, 504) and i < tries - 1:
                time.sleep(10 * (i + 1))
                last = (e.code, body)
                continue
            return e.code, body
        except Exception as e:  # noqa: BLE001
            last = (type(e).__name__, b"")
            time.sleep(5 * (i + 1))
    return last


def release():
    """End of this run's Nasdaq work: hand the one-at-a-time lease back."""
    import ndl_limit as NL
    try:
        NL.release(CALLER["v"])
    except Exception:  # noqa: BLE001
        pass


def export_rows(table, params, wait_s=900):
    """Bulk export (one zipped CSV) for a filtered table: yields dict rows. Streams through a temp file."""
    q = dict(params or {})
    q.update({"qopts.export": "true", "api_key": key()})
    url = API + table + ".json?" + urllib.parse.urlencode(q)
    link, t0 = None, time.time()
    while time.time() - t0 < wait_s:
        st, raw = _get(url)
        if st == 403:
            raise PermissionError(table)
        if st != 200:
            raise RuntimeError("%s export HTTP %s %s" % (table, st, raw[:160]))
        f = (json.loads(raw).get("datatable_bulk_download") or {}).get("file") or {}
        if f.get("link") and f.get("status") in ("fresh", "regenerating"):
            link = f["link"]
            break
        time.sleep(15)
    if not link:
        raise RuntimeError("%s export not ready after %ds" % (table, wait_s))
    with tempfile.TemporaryFile() as tmp:
        req = urllib.request.Request(link, headers=UA)
        with urllib.request.urlopen(req, timeout=600) as h:
            while True:
                chunk = h.read(1 << 22)
                if not chunk:
                    break
                tmp.write(chunk)
        tmp.seek(0)
        with zipfile.ZipFile(tmp) as z:
            for name in z.namelist():
                if not name.lower().endswith(".csv"):
                    continue
                with z.open(name) as fh:
                    for row in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", newline="")):
                        yield row
