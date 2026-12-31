# read-only: today's risk readings of every engine, and the free series a risk on / risk off call can be tested on
import json, gzip, time, sys, os, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
import boto3
import jh_pass  # noqa
from managed_secret import managed_secret
s3 = boto3.client("s3"); B = "justhodl-dashboard-live"
os.makedirs("out/docs", exist_ok=True)
def get(k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
DOCS = """data/regime-verdict.json data/regime-verdict/history.json data/crisis-score.json data/alarm-board.json data/regime.json data/quant-tools/regime.json
data/combined-score.json data/beta-leaders.json data/earnings-growth.json data/cross-asset-regime.json data/vol-regime.json data/canary-warroom.json data/systemic-stress.json
data/verdict.json data/plumbing-gauges.json data/regime-composite.json data/quant-tools.json data/quant-tools/timing.json data/quant-tools/market.json data/quant-tools/spx.json
data/regime-map.json data/risk-regime.json data/risk-gate.json data/risk-radar.json data/decision-desk.json data/decision-desk/history.json data/live-scorecard.json data/buy-check.json
data/buy-check/history.json data/sp500-breadth.json data/sp500-levels.json data/crisis-score/history.json data/dollar-radar.json data/tool-verdicts.json data/best-trades.json
data/market-cycle.json data/beta-leaders/series.json data/khalid-indicators.json data/boom-signs.json data/where-to-hide.json data/sell-signals.json data/watch-barometers/plug.json
data/systematic-flows.json data/defcon.json data/risk-monitor.json data/tail-risk.json data/market-internals.json data/crypto-intel.json data/carry-trade.json data/sentiment.json data/ciss-sovereign-history.json""".split()
def doc(k):
    try:
        o = s3.head_object(Bucket=B, Key=k); b = get(k); open("out/docs/" + k.replace("/", "~"), "wb").write(b)
        return k, len(b), str(o["LastModified"])[:16]
    except Exception as e: return k, "MISSING", type(e).__name__
with ThreadPoolExecutor(12) as p:
    for r in p.map(doc, DOCS): print(*r)
for pre in ("asset-returns-bank/", "market-cycle-bank/v1/", "asset-performance-bank/", "risk-engine-bank/v1/", "data/warm/ofr", "data/ofr", "data/warm/stfm", "data/repo", "data/warm/crypto"):
    ks = [o["Key"] for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=pre, PaginationConfig={"MaxItems": 400}) for o in pg.get("Contents", [])]
    print(pre, len(ks), " ".join(k[len(pre):] for k in ks[:120]))
fk = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
S = {}
def http(u, h=None):
    for k in range(4):
        try:
            b = urllib.request.urlopen(urllib.request.Request(u, headers=h or {"User-Agent": "Mozilla/5.0", "Accept-Encoding": "gzip"}), timeout=60).read()
            return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as e: err = e; time.sleep(2 * (k + 1))
    raise RuntimeError(type(err).__name__ + str(getattr(err, "code", "")))
def fred(i):
    o = json.loads(http("https://api.stlouisfed.org/fred/series/observations?file_type=json&observation_start=1985-01-01&series_id=%s&api_key=%s" % (i, fk)))
    return [(x["date"], float(x["value"])) for x in o["observations"] if x["value"] not in (".", "")]
def own(i):
    o = json.loads(http("https://justhodl-data-proxy.raafouis.workers.dev" + i)); out = {}
    from datetime import datetime, timedelta
    for b in o.get("bars") or o.get("obs") or []:
        t, v = (b[0], b[-1]) if isinstance(b, (list, tuple)) else (b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c", b.get("value", b.get("v")))))
        if v is not None: out[t[:10] if isinstance(t, str) else (datetime(1970,1,1)+timedelta(seconds=t/1000 if abs(t)>4e10 else t)).date().isoformat()] = float(v)
    return sorted(out.items())
def yahoo(sym):
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    x = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=315532800&period2=%d&interval=1d" % (urllib.parse.quote(sym), time.time() + 86400)))["chart"]["result"][0]
    z = ZoneInfo(x["meta"].get("exchangeTimezoneName") or "UTC")
    return sorted({datetime.fromtimestamp(t, z).date().isoformat(): p for t, p in zip(x["timestamp"], x["indicators"]["quote"][0]["close"]) if p}.items())
FRED = """VIXCLS VXVCLS VXNCLS BAA10Y AAA10Y DGS3MO DTB3 DGS1 DGS2 DGS5 DGS10 DGS20 DGS30 DFII10 T10Y2Y T10Y3M T10YIE T5YIFR DFF SOFR IORB IOER RRPONTSYAWARD TEDRATE DCPN3M DCPF3M CPF3M CPN3M NFCI ANFCI NFCIRISK NFCICREDIT STLFSI4 WALCL WTREGEN RRPONTSYD
DTWEXBGS DTWEXB DTWEXEMEGS DTWEXAFEGS DEXJPUS DEXUSAL DEXSZUS DEXMXUS DEXUSEU DEXUSUK DEXCAUS DEXKOUS DEXBZUS DEXINUS DEXSFUS DEXUSNZ DCOILWTICO DCOILBRENTEU BAMLH0A0HYM2 BAMLH0A3HYC BAMLC0A0CM BAMLH0A1HYBB BAMLHYH0A0HYM2TRIV BAMLCC0A0CMTRIV BAMLEMCBPIOAS TB3MS USREC ICSA SAHMREALTIME PCOPPUSDM DRTSCILM GVZCLS OVXCLS EVZCLS VXEEMCLS""".split()
WH = "BAMLH0A0HYM2 BAMLH0A3HYC BAMLC0A0CM BAMLH0A1HYBB BAMLHYH0A0HYM2TRIV BAMLCC0A0CMTRIV BAMLEMCBPIOAS".split()
YA = "^GSPC ^IXIC ^NDX ^RUT ^VIX ^VIX3M ^VVIX ^SKEW ^MOVE ^SOX ^DJU ^DJT ^DJI ^990100-USD-STRD VEIEX ^N225 ^GDAXI ^HSI ^FTSE DX-Y.NYB CL=F GC=F SI=F HG=F BTC-USD ETH-USD ^SPGSCI ^BCOM ^NYA ^XAU ^BKX ^RUA ^SP500EW AUDJPY=X SPHB SPLV XLY XLP XLU XLK XLF XLI XLB HYG LQD IEF TLT SHY GLD EEM IWM RSP JNK EMB MTUM USMV KRE FXA FXY ^RVX ^CPC ^CPCE LQDH QQQ".split()
def job(a):
    kind, i = a
    for _ in range(2):
        try:
            r = {"fred": fred, "wh": lambda x: own("/series?id=" + urllib.parse.quote("FRED:" + x)), "ya": yahoo, "bank": lambda x: [(d, v) for d, v in json.loads(get("asset-returns-bank/%s.json.gz" % urllib.parse.quote(x, safe=""))).get("rows", []) if v],
                 "ofr": lambda x: ofr()}[kind](i)
            return kind + ":" + i, r
        except Exception as e: err = "%s %s" % (type(e).__name__, str(e)[:80])
    return kind + ":" + i, err
def ofr():
    import csv, io
    rows = list(csv.reader(io.StringIO(http("https://www.financialresearch.gov/financial-stress-index/data/fsi.csv").decode()))); print("OFR", rows[0], rows[1], rows[-1])
    return [rows[0]] + rows[1:]
banks = [o["Key"].split("/")[-1][:-8] for o in s3.list_objects_v2(Bucket=B, Prefix="asset-returns-bank/").get("Contents", []) if o["Key"].endswith(".json.gz")]
jobs = [("fred", i) for i in FRED] + [("wh", i) for i in WH] + [("ya", i) for i in YA] + [("bank", urllib.parse.unquote(i)) for i in banks] + [("ofr", "fsi")]
with ThreadPoolExecutor(8) as p:
    for k, r in p.map(job, jobs):
        if isinstance(r, str) or not r: print("FAIL", k, r)
        else:
            S[k] = r
            if k != "ofr:fsi": print(k, len(r), r[0][0], r[-1][0], r[-1][1])
json.dump(S, gzip.open("out/series.json.gz", "wt"))
