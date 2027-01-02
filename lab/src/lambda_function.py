"""justhodl-qe-qt: what the Fed is doing with its bonds, every QE and QT program since 2008, and how near the next one is.

Khalid, 2027-01-02: "I want you to build an engine and page that tracks only QE and QT", and before that "Us treasury 30 yesy yield dumping hard
always suggest fed is about to start qe. Also add any metric that precede and force fed to restart QE".
The programs and their dates are in qq_facts.py, the signs and their test in qq_core.py, the page's document in qq_build.py.

Reads   the Federal Reserve's weekly balance sheet, rates and the economy (FRED); ICE BofA spreads (our warehouse's long history, FRED's newest days);
        the S&P 500, bank stocks, MOVE, the dollar index and gold (data proxy, Yahoo); central banks' balance sheets (BIS, one file);
        data/fed-buying.json (the New York Fed's operations, schedule and monthly amounts), data/repo-history/GC_SURVEY.json, data/cb-tone.json,
        data/auction-lab/history.json
Keeps   qe-qt-bank/v1/rows.json.gz (private): the last good copy of every source
Writes  data/qe-qt.json (the page), data/qe-qt/history.json (its charts), data/qe-qt/phone.json (the phone app)
Once a day, 14:10 UTC. Starts nothing, trades nothing, sends nothing. It never opens a buy: the Copp switch and the crisis alarm decide that."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import csv
import gzip
import io
import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor

import jh_pass  # noqa: F401  (the site's sign-in door)
import qq_build as B

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, PHONE, BANK = "data/qe-qt.json", "data/qe-qt/history.json", "data/qe-qt/phone.json", "qe-qt-bank/v1/rows.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BIS = "https://data.bis.org/static/bulk/WS_CBTA_csv_col.zip"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=%s&api_key=%s"
WEEKLY = "WALCL WSHOSHO WSHOBL WSHONBNL WSHONBIIL WSHOICL WSHOMCB WSHOFADSL WRESBAL WTREGEN SWPT WLCFLPCL".split()
SERIES = WEEKLY + ("DGS30 DGS20 DGS10 DFF DFEDTAR DFEDTARU DFEDTARL SOFR IORB RRPONTSYD TLAACBW027SBOG VIXCLS ICSA SAHMREALTIME UNRATE PCEPILFE T10YIE "
                   "MORTGAGE30US USREC").split()
ENDED = ("DFEDTAR",)
SPREADS = {"hy": "BAMLH0A0HYM2", "ccc": "BAMLH0A3HYC", "ig": "BAMLC0A0CM"}
YAHOO = {"spx": "^GSPC", "banks": "^BKX", "move": "^MOVE", "dxy": "DX-Y.NYB", "gold": "GC=F", "y30now": "^TYX"}
OURS = {"buying": "data/fed-buying.json", "buyhist": "data/fed-buying/money-history.json", "gc": "data/repo-history/GC_SURVEY.json", "tone": "data/cb-tone.json", "auctions": "data/auction-lab/history.json"}
_lock, _key = threading.Lock(), {}


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def web(url, tries=3, plain=False):
    for k in range(tries):
        try:
            q = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(q, timeout=90) as f:
                b = f.read()
            b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
            return b if plain else json.loads(b)
        except Exception as exc:  # noqa: BLE001
            if k == tries - 1:
                raise RuntimeError(type(exc).__name__ + " " + str(getattr(exc, "code", ""))) from None      # an address may hold a key: never in a message
            time.sleep(3 * (k + 1))


def fred(sid, start="1950-01-01"):
    with _lock:                                                          # FRED allows two questions a second
        if "k" not in _key:
            from managed_secret import managed_secret
            _key["k"] = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)).strip()
        time.sleep(.52)
    return {x["date"]: float(x["value"]) for x in web(FRED % (sid, start, _key["k"]))["observations"] if x["value"] not in (".", "")}


def spread(sid):
    d = {a: float(v) for a, v in web(PROXY + "/series?id=FRED:" + sid).get("obs") or [] if v is not None}
    try:
        d.update(fred(sid, max(d)[:8] + "01"))
    except Exception as exc:  # noqa: BLE001 - the warehouse has its own daily refresh
        print("[qe-qt] newest days of %s: %s" % (sid, exc))
    return d


def bars(sym):
    got = web(PROXY + "/yf-ohlc?range=max&interval=1d&nowarehouse=1&symbol=" + urllib.parse.quote(sym, safe="")).get("bars") or []
    return {time.strftime("%Y-%m-%d", time.gmtime(x["time"])): x["close"] for x in got if x.get("close")}


def assets(blob):
    """the BIS file of central banks' total assets -> {area: {"n": name, "own": {month: billions of its money}, "usd": {...}}}"""
    z = zipfile.ZipFile(io.BytesIO(blob))
    rows = csv.DictReader(io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8-sig"))
    out = {}
    for x in rows:
        if x["FREQ"] == "M" and x["REF_AREA"] in B.F.BANKS and x["COMP_METHOD"] == "B" and x["TRANSFORMATION"] == "B" and x["UNIT_MULT"] == "9":
            v = {k: float(q) for k, q in x.items() if k and re.fullmatch(r"\d{4}-\d\d", k) and k >= "1995-01" and q not in ("", "NaN", None)}
            out.setdefault(x["REF_AREA"], {})["usd" if x["UNIT_MEASURE"] == "USD" else "own"] = v
    return out


def gather(s3, today):
    """every source, or its last good copy -> ({name: rows}, [names that are copies])"""
    try:
        old = raw(s3, BANK)
    except Exception:  # noqa: BLE001 - the first run has none
        old = {}
    jobs = {k: (lambda k=k: fred(k)) for k in SERIES if not (k in ENDED and old.get(k))}
    jobs.update({k: (lambda v=v: spread(v)) for k, v in SPREADS.items()})
    jobs.update({k: (lambda v=v: bars(v)) for k, v in YAHOO.items()})
    jobs["world"] = lambda: assets(web(BIS, plain=True))
    jobs.update({k: (lambda v=v: raw(s3, v)) for k, v in OURS.items()})
    got, kept = {k: v for k, v in old.items()}, []
    with ThreadPoolExecutor(8) as ex:
        runs = {k: ex.submit(f) for k, f in jobs.items()}
        for k, f in runs.items():
            try:
                new = f.result()
                if k not in OURS and len(new) < .9 * len(old.get(k) or []):
                    raise RuntimeError("only %d rows" % len(new))
                if not new:
                    raise RuntimeError("empty")
                got[k] = new
            except Exception as exc:  # noqa: BLE001
                print("[qe-qt] %s: %s, copy %s" % (k, exc, "kept" if k in old else "missing"))
                kept.append(k)
    for k in YAHOO:                                                      # a day that is still running is not a close
        got[k] = {d: v for d, v in (got.get(k) or {}).items() if d < today}
    return got, kept


def put(s3, key, doc, private=False):
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode(), 6), ContentType="application/json", ContentEncoding="gzip",
                  CacheControl="no-store" if private else "public, max-age=300")


def run(s3, now=None, write=True):
    t0 = time.time()
    now = now or t0
    today, made = time.strftime("%Y-%m-%d", time.gmtime(now)), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    got, kept = gather(s3, today)
    missing = [k for k in ("WSHOSHO", "WSHOMCB", "WSHOBL", "DGS30", "spx", "buying", "DFEDTARU") if not got.get(k)]
    if missing:
        raise RuntimeError("nothing at all for %s: yesterday's page stays" % ", ".join(missing))
    doc, hist, phone = B.build(today, made, got, kept)
    if write:
        put(s3, BANK, got, private=True)
        put(s3, HIST, hist)
        put(s3, PHONE, phone)
        put(s3, DOC, doc)
    print("[qe-qt] %s since %s, QE next level %s, %d signs lit, %d copies, %.0f s" % (doc["now"]["state"], doc["now"]["since"], doc["next"]["level"], doc["next"]["lit"], len(kept), time.time() - t0))
    return doc


def lambda_handler(event, context):
    import boto3
    from botocore.config import Config
    doc = run(boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32, retries={"max_attempts": 6})))
    return {"ok": True, "generated_at": doc["generated_at"], "state": doc["now"]["state"], "level": doc["next"]["level"]}
