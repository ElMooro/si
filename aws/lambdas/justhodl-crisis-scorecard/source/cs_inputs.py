"""Reading the inputs: the site's own warehouse (FRED copies through its resolver), the OFR Financial Stress Index,
the ECB CISS weekly history the ciss-stress engine keeps, the S&P 500's daily bars and the canary record.
Every reader returns plain data; nothing here is computed."""
import csv
from datetime import datetime, timezone
import gzip
import io
import json
import time
import urllib.parse
import urllib.request

from cs_series import Series

RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id="
OFR_FSI = "https://www.financialresearch.gov/financial-stress-index/data/fsi.csv"
UA = {"User-Agent": "JustHodl-CrisisScorecard/1.0"}

# id -> (rhythm, publication lag in days)
FRED = {
    "STLFSI4": ("w", 6), "NFCI": ("w", 5), "ANFCI": ("w", 5), "KCFSI": ("m", 45),
    "VIXCLS": ("d", 1), "BAMLH0A0HYM2": ("d", 1), "BAMLC0A0CM": ("d", 1), "BAMLH0A1HYBB": ("d", 1),
    "BAMLH0A2HYB": ("d", 1), "BAMLH0A3HYC": ("d", 1), "BAMLEMCBPIOAS": ("d", 1), "BAMLEMHBHYCRPIOAS": ("d", 1),
    "BAMLC0A4CBBB": ("d", 1), "BAMLC0A1CAAA": ("d", 1), "T10Y2Y": ("d", 1), "DTWEXBGS": ("d", 3), "DTWEXB": ("d", 3),
    "DTB3": ("d", 1), "DGS10": ("d", 1), "SOFR": ("d", 1), "SOFR99": ("d", 1), "DFF": ("d", 1), "EFFR": ("d", 1),
    "IORB": ("d", 1), "IOER": ("d", 1), "OBFR": ("d", 1), "DCPF3M": ("d", 1), "TEDRATE": ("d", 1),
    "WALCL": ("w", 2), "WRESBAL": ("w", 2), "RRPONTSYD": ("d", 1), "WTREGEN": ("w", 2), "WLCFLPCL": ("w", 2),
    "H41RESPPALDKNWW": ("w", 2), "SWPT": ("w", 2), "WLCFLL": ("w", 2), "TERAUCT": ("w", 2), "GDP": ("q", 120),
}
OFR_COLS = {"OFR FSI": "ofr_fsi", "Credit": "ofr_credit", "Funding": "ofr_funding", "Volatility": "ofr_volatility",
            "Safe assets": "ofr_safe_assets", "Equity valuation": "ofr_equity"}


def get(url, timeout=45):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def fred(deadline, pause=0.5, fetch=get, sleep=time.sleep, clock=time.monotonic, ids=None):
    """Each series once from the warehouse resolver; a refused one is reported, never retried in a loop."""
    out, errors, n = {}, {}, 0
    for sid in ids or FRED:
        if clock() >= deadline:
            errors[sid] = "not asked: out of time"
            continue
        if n:
            sleep(pause)
        n += 1
        freq, lag = FRED[sid]
        for attempt in (1, 2):
            try:
                p = json.loads(fetch(RESOLVER + urllib.parse.quote("fred:" + sid, safe="")))
                s = Series(sid, p.get("obs") or [], freq=freq, lag=lag)
                if len(s) < 10:
                    raise ValueError("too few observations")
                out[sid] = s
                errors.pop(sid, None)
                break
            except Exception as exc:  # noqa: BLE001 - one refused series must not cost the others
                errors[sid] = type(exc).__name__
                if attempt == 1:
                    sleep(2.0)
    return out, errors


def ofr(fetch=get):
    """The OFR Financial Stress Index and its five parts, daily since 2000 (published with about a two-day lag)."""
    text = fetch(OFR_FSI, timeout=60).decode("utf-8", "replace")
    rows = list(csv.reader(io.StringIO(text)))
    head = rows[0]
    cols = {OFR_COLS[h]: i for i, h in enumerate(head) if h in OFR_COLS}
    pts = {k: [] for k in cols}
    for r in rows[1:]:
        if not r or not r[0][:4].isdigit():
            continue
        for k, i in cols.items():
            if i < len(r) and r[i] not in ("", "NA", "."):
                pts[k].append((r[0], r[i]))
    return {k: Series(k, v, freq="d", lag=2) for k, v in pts.items()}


def ciss(doc):
    """CISS / SovCISS weekly closes from data/ciss-sovereign-history.json (the last daily reading of each week)."""
    out = {}
    for k, s in ((doc or {}).get("series") or {}).items():
        if (k.startswith(("CISS_", "SOV_")) or k in ("EA_CISS", "EA_SOV_GDP", "EA_SOV_EQ")) and isinstance(s, dict) and s.get("d"):
            out[k] = Series(k, list(zip(s["d"], s["v"])), freq="d", lag=3)
    return out


def spx(doc, since=1990):
    pts = []
    for b in (doc or {}).get("bars") or []:
        try:
            d = datetime.fromtimestamp(int(b[0]), tz=timezone.utc).date()
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        if d.year >= since and b[4]:
            pts.append((d.isoformat(), b[4]))
    return Series("SPX", pts, freq="d", lag=0)


def s3_json(client, bucket, key):
    raw = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
