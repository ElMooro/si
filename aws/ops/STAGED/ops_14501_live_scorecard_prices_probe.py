"""ops 14501 - read-only: can every logged call be priced, and with dividends? (live scorecard, Khalid 2026-12-21 22:02 UTC).

Reads, changes nothing: last bank session of every fund a call would be graded on, Yahoo history for the few instruments without a
US fund, today's forming bars file, FMP's dividend calendar over the last three weeks (does it list the bond and index funds?),
and the grading loop's ledger: first and last logged day, calls and distinct weeks per signal type. Exits 1 only when the bucket
cannot be read.
"""
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_14501_live_scorecard_prices_probe"
BUCKET = "justhodl-dashboard-live"
FUNDS = ("SPY QQQ DIA IWM MDY EFA EEM VNQ TLT IEF SHY TIP LQD HYG EMB AGG BIL GLD SLV CPER PPLT PALL USO BNO UNG UGA CORN WEAT SOYB CANE DBC UUP FXE FXY FXB "
         "FXF FXA FXC EWG EWJ EWU EWC EWQ EWY EWA EWZ EWH EWL EWT EWW EWP EWI ASHR MCHI INDA VGK FXI EIS TUR EZA CIBR BOAT XBI PHO IHI JEDI REMX BLOK ICLN URA SHY BRK-B").split()
YAHOO = ["HO=F", "CT=F", "KC=F", "LE=F", "CC=F", "KRWUSD=X", "MXNUSD=X", "BTC-USD", "ETH-USD", "INRUSD=X", "CNYUSD=X", "SGDUSD=X", "NOKUSD=X", "IHS"]


def http(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl-Probe/1.0", "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    r.heading("Live scorecard price sources (read only)")
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception as e:  # noqa: BLE001
        r.fail("bucket not readable: %s" % e)
        sys.exit(1)
    import price_bank as PB
    bank = PB.Bank(s3, BUCKET)
    bank.preload(FUNDS)
    miss = []
    for f in FUNDS:
        x = bank.equity(f)
        if x is None or not len(x) or PB.session_of(x.t[-1]) < "2026-12-18":
            miss.append([f, None if x is None or not len(x) else PB.session_of(x.t[-1])])
    r.log("funds without a current bank row: %s" % miss)
    t = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/polygon-full/today.json.gz")["Body"].read()))
    r.log("today file %s as_of %s n %s fields %s SPY %s IHS %s" % (t["session"], t["as_of"], t["n"], t["fields"], t["rows"].get("SPY"), t["rows"].get("IHS")))
    r.section("Yahoo")
    for y in YAHOO:
        try:
            d = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=1mo&events=div,splits" % urllib.parse.quote(y)))
            res = d["chart"]["result"][0]
            c = res["indicators"]["quote"][0]["close"]
            ts = res["timestamp"]
            r.log("%s n %d last %s %s tz %s ccy %s" % (y, len(ts), time.strftime("%Y-%m-%d %H:%M", time.gmtime(ts[-1])), c[-3:], res["meta"].get("exchangeTimezoneName"), res["meta"].get("currency")))
        except Exception as e:  # noqa: BLE001
            r.log("%s %s" % (y, str(e)[:120]))
    r.section("dividends")
    from managed_secret import managed_secret
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    now = datetime.now(timezone.utc).date()
    try:
        rows = json.loads(http("https://financialmodelingprep.com/stable/dividends-calendar?" + urllib.parse.urlencode({"from": (now - timedelta(days=21)).isoformat(), "to": now.isoformat(), "apikey": key})))
        by = {x.get("symbol"): x for x in rows}
        r.log("FMP dividend calendar %d rows, first %s, sample %s" % (len(rows), min(x["date"] for x in rows), json.dumps(rows[0])))
        r.log("funds listed: %s" % {f: by[f].get("adjDividend") for f in FUNDS if f in by})
        r.log("stocks sample: %s" % {f: (by[f].get("date"), by[f].get("adjDividend")) for f in ("KO", "MRK", "JNJ", "CVX", "XOM", "HD", "AVGO", "O") if f in by})
    except Exception as e:  # noqa: BLE001
        r.log("FMP dividend calendar: %s" % str(e)[:160])
    for y in ("TLT", "SPY", "HYG"):
        try:
            d = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1d&range=3mo&events=div" % y))
            ev = (d["chart"]["result"][0].get("events") or {}).get("dividends") or {}
            r.log("Yahoo %s dividends %s" % (y, [(time.strftime("%Y-%m-%d", time.gmtime(v["date"])), v["amount"]) for v in ev.values()]))
        except Exception as e:  # noqa: BLE001
            r.log("Yahoo %s: %s" % (y, str(e)[:100]))
    r.section("ledger span")
    import grade_ledger as GL
    _, rows = GL.load(s3, BUCKET)
    st, lo, ix = GL.IDX["signal_type"], GL.IDX["logged_at"], GL.IDX["status"]
    days, types = defaultdict(int), {}
    for x in rows:
        if x[ix] != "graded" or not x[lo]:
            continue
        d = x[lo][:10]
        days[d[:7]] += 1
        a = types.setdefault(x[st], [d, d, set()])
        a[0], a[1] = min(a[0], d), max(a[1], d)
        a[2].add(datetime.fromisoformat(x[lo][:10]).strftime("%G-%V"))
    r.log("graded windows by logged month: %s" % dict(sorted(days.items())))
    for k in ("smart_money", "deep_value", "screener_top_pick", "attention_distribution", "insider_cluster", "eng:ai-infra-stack", "cycle_top", "compound"):
        if k in types:
            r.log("%s first %s last %s weeks %d" % (k, types[k][0], types[k][1], len(types[k][2])))
    r.ok("probe done")
