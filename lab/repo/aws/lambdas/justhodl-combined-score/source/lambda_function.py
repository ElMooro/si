"""justhodl-combined-score - one buy, hold or sell read per asset from JustHodl's tested tools, the trend-fund replica, the
earnings surprise drift test, and alerts when a tested signal flips.

Khalid, 2026-12-19 14:02 UTC, on a list of six ("one combined score per asset", "risk parity and hierarchical risk parity",
"Black-Litterman", "trend-following fund replica", "earnings surprise drift", "alerts when a tested signal fires"):
"Build all six". Risk parity and the score-driven Black-Litterman portfolio live in justhodl-portfolio-builder (it reads this
engine's history); the rest is here.

  * Combined score (cs_assets): 53 markets (stock indexes and funds, sectors, Treasuries, credit, commodities, currencies,
    crypto), every month end since 1996. Tools: 12-1 momentum, 1/3/12-month trend, 10-month average, distance from the
    12-month high, short-term reversal, volatility managed, carry, and for risky assets the market-wide volatility risk
    premium, credit trend, VIX term structure, Fed net liquidity, beta vs leaders and risk appetite. Weights = each tool's
    1996-2010 t-statistic (zero under 1.0), frozen; checked on 2011 onward. Stocks (cs_stocks): the same blend over the S&P
    500 members was tested and kept as a record; it did not beat the picking models' value+momentum+quality blend, so a
    stock's read is that blend's rank (buy = top fifth).
  * Trend-fund replica (cs_cta / cs_trend): 1/3/12-month trend on 32 futures-like markets, risk-sized, book at 10%
    volatility, plus the 10-month trend rule for eight funds.
  * Earnings surprise drift (cs_pead): FMP actual vs estimated EPS since 1993 for current and past S&P 500 members.
  * Alerts (cs_alerts): today's state of nine tested signals against yesterday's; flips go to the SNS topic the morning
    freshness notice uses (the system's notice address) and into data/signal-alerts.json.

Reads (nothing new to pay for, no account): risk-engine-bank/v1 and asset-performance-bank/v2 (FMP daily closes, private),
the carry trade engine's cache (FRED H.10 and OECD rates), FRED (bills, Treasury yields) with the system's key, the quant
tools, beta vs leaders and picking models documents, the asset picker's monthly price bank, FMP earnings history (the
system's key; full read weekly, the earnings calendar in between) into a private bank combined-score-bank/v1/.

Writes data/combined-score.json (board, S&P 500 first, tools, record), data/combined-score/history.json (monthly scores per
market, read by the chart pane and the portfolio builder), data/combined-score/trend.json, data/combined-score/earnings.json,
data/combined-score/stocks.json, data/signal-alerts.json, data/combined-score/_state.json. Starts nothing; the only thing
it sends is the notice e-mail, and only when a tested signal flipped."""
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
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import cs_alerts as AL
import cs_assets as A
import cs_core as C
import cs_pead as P
import cs_stocks as S
import cs_trend as TR
import cs_universe as U
from short_rates import monthly_rates
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-combined-score"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
TOPIC = os.environ.get("ALERT_TOPIC_ARN", "arn:aws:sns:us-east-1:857687956942:justhodl-fleet-alerts")
SEND = os.environ.get("ALERT_EMAIL", "1") == "1"
DOC = "data/combined-score.json"
HIST = "data/combined-score/history.json"
TREND = "data/combined-score/trend.json"
EARN = "data/combined-score/earnings.json"
STOCKS = "data/combined-score/stocks.json"
ALERTS = "data/signal-alerts.json"
STATE = "data/combined-score/_state.json"
EARN_BANK = "combined-score-bank/v1/earnings.json.gz"
RISK_BANK = "risk-engine-bank/v1/%s.json.gz"
AP_BANK = "asset-performance-bank/v2/%s.json.gz"
PM_BANK = "asset-picker-bank/pm/%s.json.gz"
CARRY_CACHE = "data/carry-trade/_cache.json.gz"
PAGE = "https://justhodl.ai/combined-score.html"
UA = "JustHodl-CombinedScore/1.0"
FRED_IDS = ["DTB3", "DGS5", "DGS10", "DGS30"]
EARN_FULL_DAYS = 7
SOURCE = [
    {"name": "Financial Modeling Prep: daily and monthly dividend-adjusted closes (banked by the risk, asset performance and asset picker engines), earnings history and calendar", "url": "https://site.financialmodelingprep.com/"},
    {"name": "FRED: 3-month bill and Treasury yields; H.10 exchange rates and OECD short rates (the carry trade engine's cache)", "url": "https://fred.stlouisfed.org/"},
    {"name": "JustHodl's own published tools: quant tools (market, timing, regime), beta vs leaders, picking models", "url": "https://justhodl.ai/quant-tools.html"},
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
    return boto3.client("s3", config=Config(max_pool_connections=64))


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


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 402, 403, 404):
                break
            time.sleep((5 if e.code == 429 else 1.5) * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def fred(sid, key):
    try:
        d = http_json("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
            {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1990-01-01"}))
    except Exception:  # noqa: BLE001
        return []
    out = []
    for o in d.get("observations") or []:
        try:
            out.append((o["date"], float(o["value"])))
        except (KeyError, TypeError, ValueError):
            continue
    return out


def bank_rows(client, key):
    doc = get_json(client, key)
    return [(r[0], r[1]) for r in (doc or {}).get("rows") or [] if isinstance(r, (list, tuple)) and len(r) >= 2]


def last_day(rows):
    return max((d for d, _v in rows or []), default=None)


def read_inputs(client, fred_key, log):
    jobs = []
    for _aid, _n, _c, src, sym in U.ASSETS:
        if src == "bank":
            jobs.append((sym, RISK_BANK % urllib.parse.quote(sym, safe="")))
        elif src == "ap":
            jobs.append((sym, AP_BANK % urllib.parse.quote(sym, safe="")))
    for mk in U.CTA + ["^GSPC"]:
        if not (mk.startswith("FX:") or mk.startswith("UST")):
            jobs.append((mk, AP_BANK % urllib.parse.quote(mk, safe="")))
    seen = set()
    jobs = [j for j in jobs if not (j[0] in seen or seen.add(j[0]))]
    daily, notes = {}, {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for (sym, k), rows in zip(jobs, pool.map(lambda j: bank_rows(client, j[1]), jobs)):
            if rows:
                daily[sym] = rows
            else:
                notes[sym] = "no banked closes"
    cache = (get_json(client, CARRY_CACHE) or {}).get("inputs") or {}
    fx = {}
    for k, pts in cache.items():
        if k.startswith("fx:") and isinstance(pts, list):
            fx[k[3:]] = [(p[0], p[1]) for p in pts if isinstance(p, (list, tuple)) and len(p) >= 2]
    r3 = monthly_rates(cache)
    with ThreadPoolExecutor(max_workers=4) as pool:
        fr = dict(zip(FRED_IDS, pool.map(lambda s: fred(s, fred_key), FRED_IDS)))
    bill = C.month_means(fr.get("DTB3") or [])
    yields = {"5": C.month_last(fr.get("DGS5") or []), "10": C.month_last(fr.get("DGS10") or []),
              "30": C.month_last(fr.get("DGS30") or [])}
    pubs = {}
    for name, key in (("market", "data/quant-tools/market.json"), ("timing", "data/quant-tools/timing.json"),
                      ("regime", "data/quant-tools/regime.json"), ("qt", "data/quant-tools.json"),
                      ("beta", "data/beta-leaders/series.json"), ("picks", "data/pick-models/stocks.json")):
        pubs[name] = get_json(client, key)
        if not pubs[name]:
            notes[name] = "not read"
    beta = pubs.get("beta") or {}
    log("inputs: %d daily series, %d currencies, %d rate tables, FRED %s" % (
        len(daily), len(fx), len(r3), {k: len(v) for k, v in fr.items()}))
    return {"daily": daily, "fx": fx, "r3": r3, "yields": yields, "bill": bill,
            "yield_day": {"5": last_day(fr.get("DGS5")), "10": last_day(fr.get("DGS10")), "30": last_day(fr.get("DGS30"))}, "market": pubs.get("market") or {},
            "timing": pubs.get("timing") or {}, "spx_daily": daily.get("^GSPC") or [],
            "blead_signals": beta.get("signals") or [], "blead_first": (beta.get("d") or [None])[0]}, pubs, notes


# ------------------------------------------------------------------ earnings bank

def earnings_rows(sym, key):
    q = urllib.parse.urlencode({"symbol": sym, "limit": 1000, "apikey": key})
    data = http_json("https://financialmodelingprep.com/stable/earnings?" + q)
    rows = []
    for x in data if isinstance(data, list) else []:
        if isinstance(x, dict) and isinstance(x.get("date"), str):
            rows.append([x["date"][:10], x.get("epsActual"), x.get("epsEstimated")])
    rows.sort(key=lambda r: r[0])
    return rows


def earnings_bank(client, key, symbols, deadline, log, force=False):
    held = get_json(client, EARN_BANK) or {}
    earn = held.get("earnings") or {}
    at = held.get("full_at")
    today = date.today()
    full = force or not earn or not at or (today - date.fromisoformat(at[:10])).days >= EARN_FULL_DAYS
    note = "kept"
    if key and full:
        past = set()
        try:
            for x in http_json("https://financialmodelingprep.com/stable/historical-sp500-constituent?apikey=" + urllib.parse.quote(key)) or []:
                for f in ("symbol", "removedTicker"):
                    v = x.get(f) if isinstance(x, dict) else None
                    if isinstance(v, str) and 0 < len(v) <= 6:
                        past.add(v)
        except Exception:  # noqa: BLE001
            pass
        todo = sorted(set(symbols) | past)
        got = 0

        def one(s):
            if time.time() > deadline:
                return s, None
            try:
                return s, earnings_rows(s, key)
            except Exception:  # noqa: BLE001
                return s, None
        with ThreadPoolExecutor(max_workers=4) as pool:
            for s, rows in pool.map(one, todo):
                if rows:
                    earn[s] = rows
                    got += 1
        if got >= 0.5 * len(earn or todo) and got:
            at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            note = "full read: %d of %d symbols" % (got, len(todo))
        else:
            note = "full read stopped early: %d" % got
    elif key:
        try:
            cal = http_json("https://financialmodelingprep.com/stable/earnings-calendar?" + urllib.parse.urlencode(
                {"from": (today - timedelta(days=12)).isoformat(), "to": today.isoformat(), "apikey": key}))
            n = 0
            for x in cal if isinstance(cal, list) else []:
                s, d = x.get("symbol"), x.get("date")
                if s in earn and isinstance(d, str):
                    rows = {r[0]: r for r in earn[s]}
                    rows[d[:10]] = [d[:10], x.get("epsActual"), x.get("epsEstimated")]
                    earn[s] = [rows[k] for k in sorted(rows)]
                    n += 1
            note = "calendar: %d reports updated" % n
        except Exception as e:  # noqa: BLE001
            note = "calendar not read (%s)" % type(e).__name__
    if earn:
        put_json(client, EARN_BANK, {"earnings": earn, "full_at": at, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")},
                 max_age=3600)
    log("earnings bank: %s, %d symbols" % (note, len(earn)))
    return earn, note


def pm_closes(client, syms):
    def one(t):
        d = get_json(client, PM_BANK % urllib.parse.quote(t, safe=""))
        rows = [(r[0], r[1]) for r in (d or {}).get("m") or [] if isinstance(r, list) and len(r) >= 2]
        return t, C.month_closes(rows) if rows else None
    out = {}
    with ThreadPoolExecutor(max_workers=48) as pool:
        for t, mc in pool.map(one, sorted(syms)):
            if mc:
                out[t] = mc
    return out


def pick_ranks(client, syms):
    def one(t):
        d = get_json(client, "data/pick-models/s/%s.json" % urllib.parse.quote(t, safe=""))
        return t, {r[0][:7]: (r[1], r[2]) for r in (d or {}).get("rows") or [] if isinstance(r, list) and len(r) >= 3}
    out = {}
    with ThreadPoolExecutor(max_workers=48) as pool:
        for t, r in pool.map(one, sorted(syms)):
            if r:
                out[t] = r
    return out


# ------------------------------------------------------------------ run

def publish_alert(subject, body, log):
    if not SEND:
        log("alerts: e-mail off (ALERT_EMAIL)")
        return False
    try:
        import boto3
        boto3.client("sns", region_name="us-east-1").publish(TopicArn=TOPIC, Subject=subject, Message=body)
        return True
    except Exception as e:  # noqa: BLE001
        log("alerts: SNS publish failed (%s)" % type(e).__name__)
        return False


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    left = (context.get_remaining_time_in_millis() / 1000.0) if context else 880.0
    client = s3()
    fred_key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    fmp = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not fred_key:
        raise RuntimeError("no FRED key")
    today = datetime.now(timezone.utc).date().isoformat()
    inp, pubs, notes = read_inputs(client, fred_key, log)
    if len(inp["daily"]) < 30:
        raise RuntimeError("too few banked price series: %d" % len(inp["daily"]))
    tm = today[:7]
    assets = A.build_assets(inp, tm)
    last_full = assets["last_full"]
    months = C.month_range("1993-01", tm)
    rets, rf, _carry, _last = A.asset_series(inp, months)
    trend = TR.build_trend(inp, tm, rets, rf, rets.get("SPY") or {})
    log("assets: %d on the board, verdict %s; trend replica %s" % (len(assets["board"]), assets["record"]["verdict"],
                                                                   trend["verdict"]))

    # stocks and earnings
    picks = pubs.get("picks") or {}
    members = {r["t"]: r for r in picks.get("rows") or [] if isinstance(r, dict) and r.get("t")}
    deadline = t0 + max(120.0, left - 300.0)
    earn, earn_note = earnings_bank(client, fmp, list(members) + list((get_json(client, EARN_BANK) or {}).get("earnings", {}).keys()),
                                    deadline, log, force=bool(event.get("earnings_full"))) if fmp else ({}, "no FMP key")
    pm = pm_closes(client, set(members) | set(earn))
    ranks = pick_ranks(client, members)
    stocks_in = {t: {"closes": pm[t], "ranks": ranks.get(t) or {}, "name": members[t].get("name"),
                     "sector": members[t].get("sector")} for t in members if t in pm}
    st = S.build_stocks(stocks_in, rf, tm) if len(stocks_in) >= 100 else None
    ev = P.sue_events(earn, today)
    prets = {t: C.price_returns(mc) for t, mc in pm.items()}
    series, _coh = P.drift_test(ev, prets, rf, last_full)
    pead = P.record(series, rf, last_full)
    ev_pct = [(t, d, m, max(-2.0, min(2.0, p)), p) for t, d, m, _s, p in ev if C.finite(p)]
    pead_pct = P.record(P.drift_test(ev_pct, prets, rf, last_full)[0], rf, last_full)
    recent = P.recent(ev, today, set(members), {t: r.get("name") for t, r in members.items()})
    log("stocks: %d scored (blend verdict %s); earnings drift %s on %d reports" % (
        len(stocks_in), (st or {}).get("record", {}).get("verdict"), pead["verdict"], len(ev)))

    # stock rows for the page: the picking models' blend is the read (the wider blend did not beat it), the S&P 500 first
    srows = []
    blend = {r["t"]: r for r in (st or {}).get("rows") or []}
    sue_now = {r["t"]: r for r in recent}
    for t, r in members.items():
        v = r.get("vmq")
        if not C.finite(v):
            continue
        srows.append({"t": t, "n": r.get("name"), "sector": r.get("sector"), "score": round(v, 1),
                      "read": "buy" if v >= S.BUY else ("sell" if v <= S.SELL else "hold"),
                      "def": r.get("def"), "blend": (blend.get(t) or {}).get("score"),
                      "sue": (sue_now.get(t) or {}).get("sue"), "sue_date": (sue_now.get(t) or {}).get("date")})
    srows.sort(key=lambda x: -x["score"])
    spx_row = next((b for b in assets["board"] if b["id"] == "SPY"), None)

    # alerts
    rows = AL.states(assets["board"], pubs.get("market"), pubs.get("timing"), pubs.get("regime"), pubs.get("beta"),
                     pubs.get("qt"), trend.get("faber_now"), spx_verdict=assets["record"].get("spx_verdict"))
    old = get_json(client, ALERTS) or {}
    rows = AL.carry_since(old.get("states"), rows, today)
    events = AL.diff(old.get("states"), rows, today) if old.get("states") else []
    sent = False
    if events and not event.get("dry"):
        last_sent = old.get("last_sent") or {}
        sig = sorted("%s:%s" % (e["id"], e["to"]) for e in events)
        if last_sent.get("sig") != sig or last_sent.get("date") != today:
            subject, body = AL.message(events, rows, PAGE)
            sent = publish_alert(subject, body, log)
    history_ev = (events + (old.get("events") or []))[:200]
    alerts_doc = {"engine": ENGINE, "version": VERSION, "as_of": today, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                  "states": rows, "events": history_ev, "page": PAGE,
                  "delivery": "e-mail to the system's notice address (the same topic as the morning freshness notice)",
                  "last_sent": ({"date": today, "sig": sorted("%s:%s" % (e["id"], e["to"]) for e in events)} if sent else old.get("last_sent")),
                  "first_reading": not old.get("states")}
    log("alerts: %d flips, e-mail %s" % (len(events), "sent" if sent else "not sent"))

    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": today,
        "prices_to": (spx_row or {}).get("as_of"), "last_full_month": last_full,
        "source": SOURCE,
        "spx": spx_row, "board": assets["board"], "tools": assets["tools"], "weights": assets["weights"],
        "record": assets["record"],
        "rule": {"train": [C.TRAIN_START, C.TRAIN_END], "test_from": "2011-01", "t_min": C.T_MIN, "buy_pct": C.BUY_PCT,
                 "sell_pct": C.SELL_PCT, "vol_months": C.VOL_MONTHS},
        "stocks": {"verdict": (st or {}).get("record", {}).get("verdict"), "beats_vmq": (st or {}).get("record", {}).get("beats_vmq"),
                   "tools": (st or {}).get("tools"), "record": {k: v for k, v in ((st or {}).get("record") or {}).items()},
                   "read_from": "picking models' value + momentum + quality blend", "buy": S.BUY, "sell": S.SELL,
                   "top": srows[:25]},
        "trend": {"verdict": trend["verdict"], "replica": {k: trend["replica"][k] for k in ("from", "train", "test", "all", "corr_spx", "spx_worst_tenth", "crises")} if trend.get("replica") else None,
                  "faber": {k: trend["faber"][k] for k in ("from", "train", "test", "all", "corr_spx", "crises")} if trend.get("faber") else None,
                  "faber_now": trend.get("faber_now"), "positions_month": trend.get("positions_month")},
        "earnings": {"verdict": pead["verdict"], "train": pead["train"], "test": pead["test"],
                     "pct_surprise": {"train": pead_pct["train"], "test": pead_pct["test"], "verdict": pead_pct["verdict"]},
                     "reports": len(ev), "companies": len({e[0] for e in ev})},
        "alerts": {"states": rows, "recent": history_ev[:10]},
        "notes": notes, "elapsed_seconds": round(time.time() - t0, 1),
    }
    hist = {"engine": ENGINE, "as_of": today, "last_full_month": last_full, "assets": assets["history"],
            "names": assets["names"], "classes": assets["classes"],
            "aliases": {"^GSPC": "SPY", "^SPX": "SPY", "SPX": "SPY", "^NDX": "QQQ", "^RUT": "IWM", "GLD": "GLD", "GC=F": "GCUSD",
                        "XAUUSD": "GCUSD", "SI=F": "SIUSD", "XAGUSD": "SIUSD", "HG=F": "HGUSD", "CL=F": "CLUSD", "USOIL": "CLUSD",
                        "NG=F": "NGUSD", "DXY": "DX-Y.NYB", "EURUSD": "FX:EUR", "GBPUSD": "FX:GBP", "AUDUSD": "FX:AUD",
                        "USDJPY": "FX:JPY", "USDCHF": "FX:CHF", "USDCAD": "FX:CAD", "USDMXN": "FX:MXN", "BTC-USD": "BTCUSD",
                        "BTCUSDT": "BTCUSD", "ETH-USD": "ETHUSD", "ETHUSDT": "ETHUSD", "US10Y": "UST10Y", "US30Y": "UST30Y",
                        "^N225": "^N225", "^GDAXI": "^GDAXI", "^FTSE": "^FTSE", "^HSI": "^HSI"},
            "rule": doc["rule"]}
    trend_doc = dict(trend, engine=ENGINE, as_of=today)
    earn_doc = {"engine": ENGINE, "as_of": today, "verdict": pead["verdict"], "record": pead,
                "pct_surprise": pead_pct, "recent": recent[:80], "bank": earn_note, "reports": len(ev)}
    stocks_doc = {"engine": ENGINE, "as_of": today, "rows": srows, "blend": {k: v for k, v in (st or {}).items() if k != "history" and k != "rows"}}
    if event.get("dry"):
        return {"dry": True, "verdict": assets["record"]["verdict"], "spx": spx_row, "flips": len(events)}
    put_json(client, HIST, hist)
    put_json(client, TREND, trend_doc)
    put_json(client, EARN, earn_doc)
    put_json(client, STOCKS, stocks_doc)
    put_json(client, ALERTS, alerts_doc, max_age=300)
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": today, "elapsed_seconds": round(time.time() - t0, 1),
             "assets": len(assets["board"]), "stocks": len(srows), "earnings": earn_note, "flips": len(events), "sent": sent,
             "notes": notes}
    put_json(client, STATE, state, gz=False)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
