"""ops 10047 - read-only probe for Khalid's 2026-12-17 23:54 UTC ask (My heat map: DXY, ICE BofA semi-annual yield to worst and every other
metric in his system should add as a tile). Reads the data proxy's /series (warehouse), /fred and /yf-ohlc for a sample of library ids
across providers and records each answer's shape, row count, first/last date and CORS header, so the page reads them the right way."""
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
SERIES = ["fred:BAMLH0A0HYM2SYTW", "fred:BAMLH0A0HYM2", "fred:BAMLC0A0CM", "fred:DTWEXBGS", "fred:UNRATE", "fred:T10Y2Y", "fred:SOFR", "fred:M2SL",
          "lib:dol/ar539.AK.iur", "lib:risk/C_VIX", "lib:coinmetrics/btc.AdrActCnt", "lib:deribit/dvol.btc.close", "lib:dtcc/cds.FORD-MOTOR-CREDIT",
          "cboeindex:VIX6M", "official-yields:ea-aaa-10y-ecb", "eia:STEO.HSTCXUS", "lib:china-money/PBoC-tables.money.m2", "lib:cftc/disagg_combined.0233DR.oi",
          "bis:WS_CBPOL/D.US", "imf:IFS/M.US.FPOLM_PA", "ecb:EXR/D.USD.EUR.SP00.A", "lib:cryptoquant/On-chain.btc-exchange-netflow"]
FRED = ["BAMLH0A0HYM2SYTW", "BAMLH0A0HYM2", "DTWEXBGS", "UNRATE"]
YF = ["DX-Y.NYB", "^MOVE", "^VIX", "^VVIX", "GC=F", "CL=F", "EURUSD=X", "^N225", "000001.SS", "BAMLH0A0HYM2SYTW", "DXY"]


def get(url):
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Origin": "https://justhodl.ai"})
        with urllib.request.urlopen(req, timeout=40) as res:
            body = res.read()
            return res.status, res.headers.get("Access-Control-Allow-Origin"), body, time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Access-Control-Allow-Origin") if e.headers else None, e.read()[:300], time.time() - t0
    except Exception as e:  # noqa: BLE001
        return None, None, str(e)[:200].encode(), time.time() - t0


def shape(body):
    try:
        j = json.loads(body.decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return "not json: %r" % body[:120]
    if isinstance(j, list):
        return "list n=%d first=%s last=%s" % (len(j), json.dumps(j[0])[:120] if j else None, json.dumps(j[-1])[:120] if j else None)
    keys = list(j.keys())[:25]
    rows = None
    for k in ("bars", "ohlc", "results", "obs", "points", "data", "observations", "values"):
        if isinstance(j.get(k), list):
            rows = (k, j[k])
            break
    meta = {k: j[k] for k in keys if not isinstance(j.get(k), (list, dict))}
    s = "keys=%s meta=%s" % (keys, json.dumps(meta)[:500])
    if rows:
        s += " rows[%s] n=%d first=%s last=%s" % (rows[0], len(rows[1]), json.dumps(rows[1][0])[:140] if rows[1] else None, json.dumps(rows[1][-1])[:140] if rows[1] else None)
    if isinstance(j.get("chart"), dict):
        try:
            r = j["chart"]["result"][0]
            s += " yahoo-chart n=%d meta=%s" % (len(r.get("timestamp") or []), json.dumps({k: r["meta"].get(k) for k in ("symbol", "currency", "regularMarketPrice", "regularMarketTime")}))
        except Exception:  # noqa: BLE001
            pass
    return s


with report("ops_10047_my_heatmap_metric_routes_probe") as r:
    r.heading("Metric routes for My heat map")
    for sid in SERIES:
        st, cors, body, dt = get(PROXY + "/series?id=" + urllib.request.quote(sid, safe=""))
        r.log("series %s -> %s cors=%s %.1fs %s" % (sid, st, cors, dt, shape(body) if st == 200 else body[:200]))
    for f in FRED:
        st, cors, body, dt = get(PROXY + "/fred?series=%s&obs=400" % f)
        r.log("fred %s -> %s cors=%s %.1fs %s" % (f, st, cors, dt, shape(body) if st == 200 else body[:200]))
    for y in YF:
        st, cors, body, dt = get(PROXY + "/yf-ohlc?symbol=%s&range=2y&interval=1d" % urllib.request.quote(y, safe=""))
        r.log("yf %s -> %s cors=%s %.1fs %s" % (y, st, cors, dt, shape(body) if st == 200 else body[:200]))
    r.ok("probe recorded")
