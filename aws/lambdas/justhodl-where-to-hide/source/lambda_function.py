"""justhodl-where-to-hide - which asset classes, funds and stocks swing the least and fall the least when the S&P 500 breaks.

Khalid, 2026-12-30 17:17 UTC: "add another engine and page called where to hide for stocks and etfs and asset classes that are the least
volatile and they dump the least during any crisis".

Once a day, after his private Sharadar bank took the day's closes (11:40 UTC): carries the monthly record of every stock and fund
(scripts/where_to_hide_record.py) on by the days since, ranks them, builds the asset classes back to 1986 from the system's own banks,
FRED and older funds, and writes
  data/where-to-hide.json           the page: asset classes, the best of each kind of fund, the best stocks, what is changing
  data/where-to-hide/all.json       every ranked name with its falls in each crisis (ranks, percents and states, never a price)
  data/where-to-hide/history.json   one line a day of what stood first
The old funds' daily history is read from FMP once and kept in where-to-hide-bank/v1/a/ (private).  Starts nothing, asks no paid AI."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import jh_pass  # noqa: F401 - the data proxy asks who is reading
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import wh_assets as A
import wh_build as B

ENGINE, VERSION = "justhodl-where-to-hide", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, ALL, HISTORY = "data/where-to-hide.json", "data/where-to-hide/all.json", "data/where-to-hide/history.json"
PACK, OLD = "where-to-hide-bank/v1/names.json.gz", "where-to-hide-bank/v1/a/%s.json.gz"
ASSET_BANK, DAY = "asset-returns-bank/%s.json.gz", "sharadar-bank/%s/d/%s/%s.json.gz"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
WINDOWS = [("1985-01-01", "1999-12-31"), ("2000-01-01", "2014-12-31"), ("2015-01-01", None)]
_S3 = None


def client():
    global _S3
    if _S3 is None:
        import boto3
        from botocore.config import Config
        _S3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=16, retries={"max_attempts": 4}))
    return _S3


def get(key):
    try:
        b = client().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as ex:  # noqa: BLE001
        if "NoSuchKey" in repr(ex) or "404" in repr(ex):
            return None
        raise
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def put(key, doc, public=True):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json", "CacheControl": "max-age=300" if public else "no-store"}
    if public:
        kw["ContentEncoding"] = "gzip"
    client().put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=45, tries=3):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl)", "Accept": "application/json"}), timeout=timeout) as f:
                return json.loads(f.read())
        except Exception:  # noqa: BLE001
            if k == tries - 1:
                raise
            time.sleep(1.5 * (k + 1))


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def fmp(sym, since, to=None):
    """[(day, close)] with dividends counted where FMP has them (an index has none)"""
    for path, field in (("dividend-adjusted", "adjClose"), ("light", "price")):
        if sym.startswith("^") and field == "adjClose":
            continue
        q = {"symbol": sym, "from": since, "apikey": fmp_key()}
        if to:
            q["to"] = to
        d = http("https://financialmodelingprep.com/stable/historical-price-eod/%s?%s" % (path, urllib.parse.urlencode(q)))
        v = {x["date"][:10]: x.get(field) or x.get("close") for x in d if isinstance(x, dict) and x.get("date")} if isinstance(d, list) else {}
        v = {k: float(x) for k, x in v.items() if x and x > 0}
        if v:
            return sorted(v.items())
    return []


def old_fund(sym, today):
    """a fund or index of the private shelf: the whole history once, then the last weeks; asked whole again when a payout moved its past"""
    key = OLD % urllib.parse.quote(sym, safe="")
    held = get(key) or {}
    rows = [tuple(x) for x in held.get("rows") or []]
    try:
        if rows:
            if held.get("seen") == today:
                return rows
            new = fmp(sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=20)).isoformat())
            have = dict(rows)
            both = [d for d, _ in new if d in have]
            if both and abs(dict(new)[both[0]] / have[both[0]] - 1) > .002:              # a payout changed every close before it by the same factor
                f = dict(new)[both[0]] / have[both[0]]
                rows = [(d, v * f) for d, v in rows if d < both[0]]
                have = dict(rows)
            have.update(new)
            rows = sorted(have.items())
        else:
            got = {}
            for a, b in WINDOWS:
                got.update(fmp(sym, a, b))
            rows = sorted(got.items())
        if rows:
            put(key, {"sym": sym, "rows": rows, "seen": today}, public=False)
    except Exception as ex:  # noqa: BLE001
        print("[hide] %s: kept the shelf (%s)" % (sym, type(ex).__name__))
    return rows


def fred(sid):
    """[(day, value)] of a FRED series with its whole history, from the system's own warehouse"""
    d = http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), 60)
    out = {}
    for o in d.get("obs") or []:
        try:
            out[str(o[0])[:10]] = float(o[1])
        except (TypeError, ValueError, IndexError):
            pass
    return sorted(out.items())


def reader(today):
    seen = {}

    def read(source, code):
        k = (source, code)
        if k not in seen:
            try:
                if source == "bank":
                    seen[k] = [(x[0], x[1]) for x in (get(ASSET_BANK % urllib.parse.quote(code, safe="")) or {}).get("rows") or []]
                elif source == "fmp":
                    seen[k] = old_fund(code, today)
                else:
                    seen[k] = fred(code)
            except Exception as ex:  # noqa: BLE001
                print("[hide] %s %s not read: %s" % (source, code, type(ex).__name__))
                seen[k] = []
        return seen[k]
    return read


def new_days(after, today):
    """the stock and fund day files later than the record"""
    d, want = date.fromisoformat(after) + timedelta(days=1), []
    while d.isoformat() <= today and len(want) < 80:
        if d.weekday() < 5:
            want.append(d.isoformat())
        d += timedelta(days=1)
    with ThreadPoolExecutor(8) as ex:
        s, f = list(ex.map(lambda x: get(DAY % ("sep", x[:4], x)), want)), list(ex.map(lambda x: get(DAY % ("sfp", x[:4], x)), want))
    return [(x, a, b) for x, a, b in zip(want, s, f) if a and b]


def index_line(read):
    """the S&P 500's closes since 1985: the system's daily bank, and FMP before it begins"""
    a, b = dict(read("fmp", "^GSPC")), dict(read("bank", "^GSPC"))
    a.update(b)
    return sorted(a.items())


def lambda_handler(event=None, context=None):
    t0 = time.time()
    today = datetime.now(timezone.utc).date().isoformat()
    pack = get(PACK)
    if not pack:
        raise RuntimeError("the monthly record is missing (workflow where-to-hide-record)")
    read = reader(today)
    with ThreadPoolExecutor(6) as ex:                                                  # the slow outside reads side by side
        list(ex.map(lambda p: read(*p), sorted({(p[0], p[1]) for a in A.ASSETS for p in a[4]} | {("fmp", "^GSPC"), ("bank", "^GSPC")})))
    files = new_days(pack["as_of"], today)
    acts = (get("sharadar-bank/actions.json.gz") or {}).get("rows") or []
    index = index_line(read)
    doc, every = B.document(pack, files, acts, index, read, VERSION, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    lost = [x["n"] for x in doc["assets"] if x.get("gone")]
    if not doc["stocks"] or not doc["kinds"] or len(lost) > 6:
        raise RuntimeError("too little was read to publish: %d stocks, %d kinds, asset classes missing %s" % (len(doc["stocks"]), len(doc["kinds"]), lost))
    sizes = {DOC: put(DOC, doc), ALL: put(ALL, every), HISTORY: put(HISTORY, B.remember(get(HISTORY), doc))}
    out = {"ok": True, "as_of": doc["as_of"], "crises": len(doc["crises"]), "assets": len(doc["assets"]) - len(lost), "missing": lost, "counts": doc["counts"], "sizes": sizes, "seconds": round(time.time() - t0, 1)}
    print("[hide] " + json.dumps(out))
    return out


if __name__ == "__main__":
    print(lambda_handler())
