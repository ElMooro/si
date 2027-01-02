"""justhodl-pick-models - the picking models hedge funds and institutions use for stocks, ETFs and other asset classes,
each tested on history since 1996, with today's rankings.

Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs and
different asset classes" (after 04:49 UTC: "keep adding whatever ones that you think would improve my system").

Stocks (S&P 500 members of each month since 1996, former members included where prices exist): residual momentum,
52-week high, industry momentum, betting against beta, buybacks (net share issuance), asset growth, Greenblatt's magic
formula, quality minus junk, and two blends (value + momentum + quality; defensive). Altman Z and Beneish M are shown as
trap flags. ETFs and other assets: sector rotation, dual momentum, country value + momentum, commodity value and momentum,
government bond carry + value + momentum. Rules fixed on 1996-2010, judged on 2011-2026 (hf_test.verdict); the page says
plainly which models showed an edge, which only cut risk and which showed none. The asset picker's own signals (12-1
momentum, low volatility, earnings yield, book to price, gross profitability, accruals, Piotroski F, earnings drift,
insider buying) are not repeated; the blends reuse book to price, earnings yield and accruals.

Reads only what the system already keeps, plus two FMP S&P 500 list calls and FRED with the system's keys:
  * asset-picker-bank/{pm,mc,fs}/<T>.json.gz  monthly dividend-adjusted closes, month-end market values, yearly statements
    with their filing days (the asset picker's private bank; read only)
  * earnings-season-bank/sectors.json.gz, data/market-map.json (sectors, today's market values)
  * risk-engine-bank/v1/<SYM>.json.gz (S&P 500, non-US, bond and sector funds), asset-performance-bank/v2/<SYM>.json.gz
    (world stock indexes, currencies, commodities): private banks, read only
  * FRED: OECD 10-year and 3-month rates for 20 countries, the 3-month bill and the 10-year Treasury
  * combined-score-bank/v1/earnings.json.gz (the combined score's private bank of report dates since 1993; read only)

Batch 4 (2026-12-22, Khalid: "Do deep research and add any tools taht hedge funds and institutional investors use that arent in
my system yet"): distance to default (Merton / KMV, with a default-risk warning on the bottom fifth), low volatility, betting
against correlation, low downside beta, low idiosyncratic volatility, same-month seasonality, earnings-month premium, gross
profitability and short-term reversal, tested the same way; tools tested and left out are listed with their numbers.

Writes data/pick-models.json (scorecard and today's rankings, S&P 500 first), data/pick-models/record.json (growth of $1 and
year-by-year results of every model since 1996), data/pick-models/stocks.json (every current member's model ranks),
data/pick-models/monthly-top.json (the value + momentum + quality blend's first ten at every month end since 1996, former
members included, with what they returned next; read by justhodl-best-trades), data/pick-models/s/<T>.json (a member's blend ranks month by month since 1996 and today's, for the chart pane) and
data/pick-models/_state.json. Descriptive only: starts nothing, logs no signal.
"""
from __future__ import annotations
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import hf_build as B
import hf_sharadar as SH
import hf_stock as H
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-pick-models"
VERSION = "1.3.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/pick-models.json"
RECORD = "data/pick-models/record.json"
STOCKS = "data/pick-models/stocks.json"
SYM = "data/pick-models/s/%s.json"
MONTHLY = "data/pick-models/monthly-top.json"
STATE = "data/pick-models/_state.json"
AP_BANK = "asset-picker-bank/%s/%s.json.gz"
RISK_BANK = "risk-engine-bank/v1/%s.json.gz"
PERF_BANK = "asset-performance-bank/v2/%s.json.gz"
SECTORS = "earnings-season-bank/sectors.json.gz"
EARN_BANK = "combined-score-bank/v1/earnings.json.gz"   # read only: report dates, for the earnings-month model
MARKET_MAP = "data/market-map.json"
SH_BANK = "sharadar-bank/"      # Khalid's private Sharadar bank (read only): the back test on members as they were
UA = "JustHodl-PickModels/1.0"
FUNDS = ["SPY", "EFA", "AGG"] + ["XLK", "XLF", "XLV", "XLY", "XLI", "XLP", "XLE", "XLU", "XLB", "XLRE", "XLC"]
MARKETS = ["^GSPC", "^FTSE", "^GDAXI", "^FCHI", "^N225", "^HSI", "^GSPTSE", "^AXJO", "^KS11", "^SSMI", "^BVSP", "^MXX", "^IBEX",
           "FTSEMIB.MI", "000001.SS", "^NSEI", "^TWII", "GBPUSD", "EURUSD", "USDJPY", "USDCAD", "AUDUSD", "USDKRW", "USDCHF",
           "USDBRL", "USDMXN", "USDCNY", "USDINR", "GCUSD", "SIUSD", "PLUSD", "PAUSD", "HGUSD", "CLUSD", "BZUSD", "NGUSD", "HOUSD",
           "RBUSD", "ZCUSX", "ZSUSX", "KEUSX", "KCUSX", "SBUSX", "CCUSD", "CTUSX", "LEUSX"]
BOND_CC = ["US", "DE", "GB", "JP", "CA", "AU", "FR", "IT", "ES", "NL", "SE", "CH", "NZ", "NO", "DK", "BE", "AT", "KR", "IE", "PT"]
FRED = ["TB3MS", "GS10", "DEXTAUS", "IUDSOIA"] + ["IRLTLT01%sM156N" % c for c in BOND_CC] + ["IR3TIB01%sM156N" % c for c in BOND_CC]
SOURCE = [
    {"name": "Financial Modeling Prep: S&P 500 members and changes, dividend-adjusted closes, market values, yearly statements with filing days (banked by the asset picker)", "url": "https://site.financialmodelingprep.com/"},
    {"name": "FRED: OECD 10-year and 3-month interest rates by country, 3-month bill, 10-year Treasury", "url": "https://fred.stlouisfed.org/"},
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=64))   # 48 readers and 32 writers run at once


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def fred(sid, key):
    d = http_json("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
        {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"}))
    out = []
    for o in d.get("observations") or []:
        try:
            out.append([o["date"], float(o["value"])])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def rows_of(doc):
    out = []
    for r in (doc or {}).get("rows") or []:
        try:
            if isinstance(r[0], str) and float(r[1]) > 0:
                out.append([r[0][:10], float(r[1])])
        except (TypeError, ValueError, IndexError):
            continue
    return out


def read_inputs(client, fmp, fred_key, log):
    cons = http_json("https://financialmodelingprep.com/stable/sp500-constituent?apikey=" + fmp)
    changes = http_json("https://financialmodelingprep.com/stable/historical-sp500-constituent?apikey=" + fmp)
    now = [H.norm_ticker(c.get("symbol")) for c in cons if c.get("symbol")]
    if len(now) < 480:
        raise RuntimeError("S&P 500 list too short: %d" % len(now))
    at = H.membership(now, changes)
    ever = set()
    for d in H.month_days(B.START, H.month_end(datetime.now(timezone.utc).date().isoformat())):
        ever |= at(d)
    ever.discard("")
    sect = get_json(client, SECTORS) or {}
    if isinstance(sect.get("sectors"), dict):
        sect = sect["sectors"]
    sectors = {k: v for k, v in sect.items() if isinstance(v, str)}
    sectors.update({H.norm_ticker(c.get("symbol")): c.get("sector") for c in cons if c.get("symbol") and c.get("sector")})
    names = {H.norm_ticker(c.get("symbol")): c.get("name") for c in cons if c.get("symbol")}
    earn = (get_json(client, EARN_BANK) or {}).get("earnings") or {}
    ann = {H.norm_ticker(t): sorted(set(r[0][:7] for r in rows if r and isinstance(r[0], str))) for t, rows in earn.items() if rows}

    def one(t):
        q = urllib.parse.quote(t, safe="")
        pm = get_json(client, AP_BANK % ("pm", q))
        if not pm or not pm.get("m"):
            return t, None
        mc = get_json(client, AP_BANK % ("mc", q)) or {}
        fs = get_json(client, AP_BANK % ("fs", q)) or {}
        if not mc.get("m") and not fs.get("years"):
            return t, None
        return t, {"m": pm["m"], "mc": mc.get("m") or [], "years": fs.get("years") or [], "sector": sectors.get(t),
                   "dead_day": pm.get("last_day") if pm.get("dead") else None, "name": names.get(t), "last_day": pm.get("last_day"),
                   "ann": ann.get(t)}
    stocks = {}
    with ThreadPoolExecutor(48) as ex:
        for t, b in ex.map(one, sorted(ever)):
            if b:
                stocks[t] = b
    log("stocks: %d of %d members since 1996 read from the asset picker's bank; report dates for %d" % (len(stocks), len(ever), len(ann)))
    mm = get_json(client, MARKET_MAP) or {}
    mcaps = {}
    for x in mm.get("tiles") or mm.get("stocks") or []:
        if isinstance(x, dict) and x.get("t") and isinstance(x.get("mc"), (int, float)) and x["mc"] > 0:
            mcaps[H.norm_ticker(x["t"])] = float(x["mc"])

    def bank(args):
        tmpl, s = args
        return s, rows_of(get_json(client, tmpl % urllib.parse.quote(s, safe="")))
    funds, markets = {}, {}
    with ThreadPoolExecutor(24) as ex:
        for s, rows in ex.map(bank, [(RISK_BANK, s) for s in FUNDS]):
            if rows:
                funds[s] = rows
        for s, rows in ex.map(bank, [(PERF_BANK, s) for s in MARKETS]):
            if rows:
                markets[s] = rows
    fr = {}
    for sid in FRED:
        try:
            fr[sid] = fred(sid, fred_key)
        except Exception as e:  # noqa: BLE001
            log("FRED %s: %s" % (sid, type(e).__name__))
        time.sleep(0.15)
    lasts = sorted(stocks[t]["last_day"] for t in now if t in stocks and stocks[t].get("last_day"))
    today = lasts[len(lasts) // 2] if lasts else datetime.now(timezone.utc).date().isoformat()   # the median member's latest close
    last_me = H.shift(H.month_end(today), -1)
    log("inputs: %d funds, %d markets, %d FRED series; latest close %s, last finished month %s" % (
        len(funds), len(markets), len(fr), today, last_me))
    return {"stocks": stocks, "now": now, "changes": changes, "funds": funds, "markets": markets, "fred": fr,
            "today": today, "last_me": last_me, "mcaps": mcaps}


def read_sharadar(client, log):
    """The S&P 500's change list, month-end closes and values (dead companies included) and statements as first reported,
    for the S&P names ever, from the private Sharadar bank; None when any part is missing (the back test then stays on the
    asset picker's bank)."""
    try:
        sp = get_json(client, SH_BANK + "sp500.json") or {}
        now, changes = sp.get("current") or [], sp.get("changes") or []
        if len(now) < 480 or not changes:
            log("sharadar: no S&P list")
            return None
        names = set(now) | {c[2] for c in changes if c and len(c) > 2 and c[0] >= "1996-01-01"}
        at = H.membership(now, SH.changes_fmp_style(changes))
        for d in H.month_days(B.SH_START, H.month_end(datetime.now(timezone.utc).date().isoformat())):
            names |= at(d)
        names.discard("")
        prices = (get_json(client, SH_BANK + "m/sep.json.gz") or {}).get("t") or {}
        prices = {t: prices[t] for t in names if t in prices}
        values = (get_json(client, SH_BANK + "m/mcap.json.gz") or {}).get("t") or {}
        values = {t: values[t] for t in names if t in values}
        info = SH.ticker_info(get_json(client, SH_BANK + "tickers.json.gz"))
        with ThreadPoolExecutor(48) as ex:
            fin = dict(ex.map(lambda t: (t, get_json(client, SH_BANK + "sf1/t/%s.json.gz" % t.replace("/", "_")) or {}), sorted(prices)))
        stocks = SH.stock_inputs(sorted(prices), prices, values, info, fin)
        log("sharadar: %d of %d S&P names with month-end closes, %d with statements" % (
            len(stocks), len(names), sum(1 for b in stocks.values() if b["years"])))
        return {"now": now, "changes": SH.changes_fmp_style(changes), "stocks": stocks}
    except Exception as e:  # noqa: BLE001 - the asset picker's bank still carries the run
        log("sharadar: not read (%s)" % type(e).__name__)
        return None


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    fmp = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    if not fmp or not fkey:
        raise RuntimeError("missing key: FMP %s, FRED %s" % (bool(fmp), bool(fkey)))
    inp = read_inputs(client, fmp, fkey, log)
    if not event.get("no_sharadar"):
        inp["sharadar"] = read_sharadar(client, log)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc, record, full, hist = B.build(inp, generated, log)
    doc.update({"version": VERSION, "source": SOURCE, "elapsed_seconds": round(time.time() - t0, 1)})
    if len(full["rows"]) < 400 or len(doc["models"]) < 15:
        raise RuntimeError("too little to publish: %d stocks, %d models" % (len(full["rows"]), len(doc["models"])))
    if event.get("dry"):
        return {"dry": True, "as_of": doc["as_of"], "counts": doc["counts"], "top": [r["t"] for r in doc["stocks"][:10]]}
    monthly = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": inp["today"], "month_end": inp["last_me"], "model": "vmq",
               "columns": ["month_end", "names [ticker, score, next month, next 3 months]", "average member next month", "members scored"],
               "rows": full.pop("monthly_top")}
    sizes = {"monthly": put_json(client, MONTHLY, monthly, max_age=3600), "doc": put_json(client, DOC, doc), "record": put_json(client, RECORD, record, max_age=3600),
             "stocks": put_json(client, STOCKS, full, max_age=1800)}
    now = {r["t"]: {"vmq": r["vmq"], "def": r["def"], "rank": r["rank"], "of": len(full["rows"]), "traps": r["traps"]} for r in full["rows"]}

    def put_sym(item):
        t, rows = item
        return put_json(client, SYM % urllib.parse.quote(t, safe=""), {"t": t, "as_of": inp["today"], "month_end": inp["last_me"],
                                                                     "now": now.get(t), "rows": rows}, max_age=21600)
    with ThreadPoolExecutor(32) as ex:
        wrote = sum(1 for _ in ex.map(put_sym, [(t, rows) for t, rows in hist.items() if rows]))
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"], "month_end": doc["month_end"],
             "counts": doc["counts"], "stocks": len(full["rows"]), "sym_written": wrote, "bytes": sizes,
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %s, %d symbol files in %.1f s" % (sizes, wrote, time.time() - t0))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
