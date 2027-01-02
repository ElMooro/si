"""justhodl-asset-picker - stocks, funds and every asset class ranked by expected return for the risk,
with every signal's record since 1996 beside the picks.

Khalid, 2026-12-17: "Im more focused on biggest gains smallest risk in all asset classes but they have to be
picked perfectly with no error". No model is free of error, so every pick carries its signal's real track record
(hit rate, average gain, worst loss), tested month by month on what was known at the time.

Stocks (S&P 500 members as of each month since 1996, former members included):
  multi-factor score: momentum (12-1), low volatility, value (earnings yield, book to price), quality (gross profit
  to assets, return on assets, low accruals, Piotroski F); earnings drift (latest surprise, revenue surprise, beat
  streak); insider buying (from 2006); accounting flags tested as vetoes (Altman Z distress, Beneish M, F <= 2).
  The blend's weights are learned walk-forward, so every blended month is out of sample.
Every asset class: stocks, styles, sectors, world, bonds, commodities, real estate, the dollar, currencies, crypto,
  scored by an estimate of the next 12 months over cash given today's growth/inflation regime and trend, divided by
  the asset's volatility; tested since 1996 against simpler rules.
Funds: a scorecard of cost, size, trading, return for the risk, trend and holdings overlap with the S&P 500.

Sources: Financial Modeling Prep (S&P 500 list and changes, dividend-adjusted closes, market values, yearly
statements with filing dates, company names), the site's own banks (earnings history from justhodl-earnings-season,
cross-asset closes from justhodl-asset-returns, insider history, 13F holders, fund universe), FRED (activity index,
consumer prices, bill and Treasury yields, ICE BofA bond total returns). Private bank: asset-picker-bank/.

Writes data/asset-picker.json, data/asset-picker/record.json, data/asset-picker/ideas.json (read by the portfolio
builder), data/asset-picker/live.json (every day's picks, graded as months pass) and data/asset-picker/_state.json.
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
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import math
import os
import re
import time
import urllib.parse
import urllib.request

import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
import pk_assets as A
import pk_backtest as B
import pk_etf as E
import pk_signals as S
import pk_universe as U
import steady_line as SL

ENGINE = "justhodl-asset-picker"
VERSION = "1.2.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/asset-picker.json"
RECORD = "data/asset-picker/record.json"
IDEAS = "data/asset-picker/ideas.json"
MIN_SAME = 24      # months like today an asset or fund needs before it is ranked among the ideas
VOL_FLOOR = 0.05   # yearly volatility below this counts as this when ranking ideas
LIVE = "data/asset-picker/live.json"
STATE = "data/asset-picker/_state.json"
BANK = "asset-picker-bank/"
EARN_BANK = "earnings-season-bank/earn/"
SECTORS = "earnings-season-bank/sectors.json.gz"
AR_BANK = "asset-returns-bank/"
INSIDER = "data/insider-history/t/"
INST = "data/institutions/t/"
FUNDS = "data/etf-universe/funds.json"
FUND_DOC = "data/etf-universe/f/"
MARKET_MAP = "data/market-map.json"
UA = "JustHodl-AssetPicker/1.0"
START = "1996-01-31"
PX_FROM = "1994-06-01"
WINDOWS = [("1994-06-01", "2005-12-31"), ("2006-01-01", "2016-12-31"), ("2017-01-01", None)]
FS_KEEP_DAYS = 45
SOURCE = [
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "S&P 500 list and changes, dividend-adjusted closes, market values, yearly statements and filing dates."},
    {"name": "FRED, Federal Reserve Bank of St. Louis", "url": "https://fred.stlouisfed.org/",
     "note": "Chicago Fed activity index, consumer prices, Treasury bill and bond yields, ICE BofA bond total returns."},
    {"name": "SEC insider filings (Forms 3, 4, 5) and 13F", "url": "https://www.sec.gov/data-research/sec-markets-data",
     "note": "Read from the site's insider history and institutions banks."},
]
STOCK_SIGNALS = {
    "mom": ("Momentum", "change over the last 12 months, skipping the latest month"),
    "lowvol": ("Low volatility", "smaller daily swings over the last year"),
    "ey": ("Earnings yield", "yearly profit against the market value"),
    "bp": ("Book to price", "book value against the market value"),
    "gpa": ("Gross profitability", "gross profit against assets (not used for banks and property)"),
    "roa": ("Return on assets", "profit against assets"),
    "accr": ("Low accruals", "profit backed by cash rather than accounting entries"),
    "fscore": ("Piotroski F-score", "nine checks of financial strength"),
    "drift": ("Earnings drift", "latest earnings and revenue surprise and the beat streak, fading as the report ages"),
    "insider": ("Insider buying", "insiders' open-market buying less selling over the last two quarters, against market value"),
}
FLAGS = {
    "altman": ("Altman Z below 1.81", "distress zone", lambda v: v < 1.81),
    "beneish": ("Beneish M above -1.78", "earnings may be managed", lambda v: v > -1.78),
    "fweak": ("Piotroski F of 2 or less", "weak finances", lambda v: v <= 2),
}


# ------------------------------------------------------------------------------------------------- plumbing
def secret(names, params):
    from managed_secret import managed_secret
    return managed_secret(names, params)


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=48, retries={"max_attempts": 4, "mode": "standard"}))


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 402, 403, 404):
                raise
            time.sleep(2.0 * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


class Fmp:
    def __init__(self, key):
        self.key = key
        self.calls = 0

    def get(self, path, **params):
        params["apikey"] = self.key
        self.calls += 1
        return http_json("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(params)))


def fred_monthly(key, sid, start="1985-01-01", agg="eop", first_release=False):
    """Monthly values; first_release=True asks ALFRED for each month's value as first published (no later revisions)."""
    q = {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": start, "frequency": "m", "aggregation_method": agg}
    if first_release:
        q = {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": start, "output_type": 4,
             "realtime_start": "1776-07-04", "realtime_end": "9999-12-31"}
    js = http_json("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q))
    out = []
    for o in js.get("observations", []):
        try:
            out.append((A.month_end(o["date"]), float(o["value"])))
        except (TypeError, ValueError, KeyError):
            continue
    return out


def bkey(kind, t):
    return "%s%s/%s.json.gz" % (BANK, kind, urllib.parse.quote(t, safe=""))


def r4(x):
    return None if x is None or not math.isfinite(x) else round(x, 4)


def strip_curve(rec):
    if not isinstance(rec, dict):
        return rec
    return {k: (strip_curve(v) if isinstance(v, dict) else v) for k, v in rec.items() if k != "curve"}


# ------------------------------------------------------------------------------------------------ stock banks
def name_key(s):
    words = re.sub(r"[^a-z0-9 ]", " ", (s or "").lower()).split()
    stop = {"inc", "corp", "corporation", "co", "company", "the", "group", "holdings", "plc", "ltd", "class", "a", "b", "and", "of", "new"}
    return [w for w in words if w not in stop]


def same_company(a, b):
    ka, kb = name_key(a), name_key(b)
    if not ka or not kb:
        return None
    return ka[0] == kb[0] or ka[0][:5] == kb[0][:5]


def daily_rows(api, sym):
    rows = {}
    for a, b in WINDOWS:
        p = {"symbol": sym, "from": a}
        if b:
            p["to"] = b
        data = api.get("historical-price-eod/dividend-adjusted", **p)
        for x in data if isinstance(data, list) else []:
            ds, v = (x.get("date") or "")[:10], x.get("adjClose")
            if len(ds) == 10 and isinstance(v, (int, float)) and v > 0:
                rows[ds] = float(v)
    return sorted(rows.items())


def monthly_from_daily(rows):
    """[[month_end, close, yearly vol of the last 252 days]] from daily rows."""
    s = S.Series(rows)
    # running sums of daily log moves make each month's 252-day volatility one subtraction (same numbers as S.vol)
    c1, c2 = [0.0], [0.0]
    for k in range(1, len(s.v)):
        x = math.log(s.v[k] / s.v[k - 1])
        c1.append(c1[-1] + x)
        c2.append(c2[-1] + x * x)
    out = []
    seen = {}
    for i, d in enumerate(s.d):
        seen[A.month_end(d)] = i
    for me, i in sorted(seen.items()):
        v = None
        lo = max(1, i - 251)
        n = i - lo + 1
        if i >= 150 and n >= 150:
            a, b = c1[i] - c1[lo - 1], c2[i] - c2[lo - 1]
            var = max(0.0, (b - a * a / n) / (n - 1))
            v = math.sqrt(var * 252)
        out.append([me, round(s.v[i], 6), r4(v)])
    return out


def last_session(today):
    """the weekday before today: the newest close a run is sure to find."""
    d = date.fromisoformat(today) - timedelta(days=1)
    while d.weekday() > 4:
        d -= timedelta(days=1)
    return d.isoformat()


def refresh_px(client, api, t, today, force=False, daily=False):
    """Monthly closes (dividends in) with volatility, refreshed once a new month has closed. daily=True (companies in the
    index now, whose running month is ranked every day) also reads the new days of the running month."""
    held = get_json(client, bkey("pm", t))
    if held and not force:
        last = held.get("last_day") or ""
        if daily and not held.get("dead") and held.get("at") != today and last < last_session(today):
            pass
        elif held.get("dead") or (last and A.month_end(last) >= A.month_end(today)) or held.get("at") == today:
            return held, "bank"
        elif last and (date.fromisoformat(today) - date.fromisoformat(held.get("at") or "2000-01-01")).days < 5 and A.month_end(last) == A.shift(A.month_end(today), -1):
            return held, "bank"
    try:
        if held and held.get("tail"):
            tail = [tuple(x) for x in held["tail"]]
            since = (date.fromisoformat(tail[-1][0]) - timedelta(days=20)).isoformat()
            data = api.get("historical-price-eod/dividend-adjusted", symbol=U.fmp_sym(t), **{"from": since})
            new = {}
            for x in data if isinstance(data, list) else []:
                ds, v = (x.get("date") or "")[:10], x.get("adjClose")
                if len(ds) == 10 and isinstance(v, (int, float)) and v > 0:
                    new[ds] = float(v)
            rows, by = SL.join(tail, new.items()) if new else (None, None)
            if rows:
                # a payout or split moves every earlier close by one factor: past months keep their moves and their swing
                old = {m[0]: [m[0], SL._short(m[1] * by), m[2]] if by != 1.0 else m for m in held["m"]}
                running = A.month_end(rows[0][0]) if not old else A.month_end(min(new))
                for m in monthly_from_daily(rows):
                    if m[0] >= running or m[0] not in old:
                        old[m[0]] = m
                tail = rows[-320:]
                doc = dict(held, m=[old[k] for k in sorted(old)], tail=tail, last_day=tail[-1][0], at=today)
                put_json(client, bkey("pm", t), doc, gz=True)
                return doc, "fmp new days"
            if not new and held.get("last_day") and (date.fromisoformat(today) - date.fromisoformat(held["last_day"])).days > 20:
                doc = dict(held, dead=True, at=today)
                put_json(client, bkey("pm", t), doc, gz=True)
                return doc, "no new prices"
        rows = daily_rows(api, U.fmp_sym(t))
    except Exception as e:  # noqa: BLE001
        return held, "kept the bank (%s)" % type(e).__name__
    if not rows:
        doc = {"t": t, "m": [], "tail": [], "last_day": None, "first_day": None, "at": today, "dead": True}
        put_json(client, bkey("pm", t), doc, gz=True)
        return doc, "not served"
    doc = {"t": t, "m": monthly_from_daily(rows), "tail": rows[-320:], "first_day": rows[0][0], "last_day": rows[-1][0], "at": today,
           "dead": (date.fromisoformat(today) - date.fromisoformat(rows[-1][0])).days > 20}
    put_json(client, bkey("pm", t), doc, gz=True)
    return doc, "fmp whole"


def refresh_mc(client, api, t, today, last_px):
    """Month-end market values (FMP historical market capitalisation)."""
    held = get_json(client, bkey("mc", t))
    if held and (held.get("dead") or held.get("at") == today or (held.get("last") and last_px and A.month_end(held["last"]) >= A.month_end(last_px))):
        return held, "bank"
    try:
        since = "1994-06-01" if not held or not held.get("m") else (date.fromisoformat(held["m"][-1][0]) - timedelta(days=40)).isoformat()
        got = {}
        start = date.fromisoformat(since)
        while start.isoformat() <= today:
            end = min(date.fromisoformat(today), date(start.year + 12, start.month, 1))
            data = api.get("historical-market-capitalization", symbol=U.fmp_sym(t), limit=10000, **{"from": start.isoformat(), "to": end.isoformat()})
            for x in data if isinstance(data, list) else []:
                ds, v = (x.get("date") or "")[:10], x.get("marketCap")
                if len(ds) == 10 and isinstance(v, (int, float)) and v > 0:
                    got[ds] = float(v)
            start = end + timedelta(days=1)
    except Exception as e:  # noqa: BLE001
        return held, "kept the bank (%s)" % type(e).__name__
    month = {m[0]: m[1] for m in (held or {}).get("m") or []}
    last = {}
    for ds, v in sorted(got.items()):
        last[A.month_end(ds)] = v
    month.update(last)
    doc = {"t": t, "m": [[k, month[k]] for k in sorted(month)], "last": max(got) if got else (held or {}).get("last"), "at": today,
           "dead": bool(last_px and (date.fromisoformat(today) - date.fromisoformat(last_px)).days > 20)}
    put_json(client, bkey("mc", t), doc, gz=True)
    return doc, "fmp"


def refresh_fs(client, api, t, today, dead=False):
    """Yearly statements joined, with the first day each was usable."""
    held = get_json(client, bkey("fs", t))
    if held:
        age = (date.fromisoformat(today) - date.fromisoformat(held.get("at") or "2000-01-01")).days
        if dead or held.get("dead") or age < FS_KEEP_DAYS:
            return held, "bank"
        ys = held.get("years") or []
        if ys:
            nxt = date.fromisoformat(ys[-1]["end"]) + timedelta(days=365 + 25)
            if date.fromisoformat(today) < nxt and age < 120:
                return held, "bank"
    try:
        got = {}
        for path in ("income-statement", "balance-sheet-statement", "cash-flow-statement"):
            data = api.get(path, symbol=U.fmp_sym(t), period="annual", limit=40)
            got[path] = data if isinstance(data, list) else []
    except Exception as e:  # noqa: BLE001
        return held, "kept the bank (%s)" % type(e).__name__
    years = S.statement_years(got["income-statement"], got["balance-sheet-statement"], got["cash-flow-statement"])
    doc = {"t": t, "years": years, "at": today, "dead": dead}
    put_json(client, bkey("fs", t), doc, gz=True)
    return doc, "fmp"


def check_identity(client, api, t, removed_names, today):
    """A ticker that left the index may now belong to another company: compare names once."""
    held = get_json(client, bkey("id", t))
    if held:
        return held
    names = sorted(removed_names.get(t) or [])
    doc = {"t": t, "index_names": names, "at": today, "same": None}
    try:
        prof = api.get("profile", symbol=U.fmp_sym(t))
        pr = prof[0] if isinstance(prof, list) and prof else {}
        nm = pr.get("companyName")
        doc["fmp_name"] = nm
        doc["sector"] = pr.get("sector")
        votes = [same_company(n, nm) for n in names]
        votes = [v for v in votes if v is not None]
        doc["same"] = (any(votes) if votes else None) if nm else None
    except Exception as e:  # noqa: BLE001
        doc["error"] = type(e).__name__
        doc["same"] = None
    put_json(client, bkey("id", t), doc, gz=True)
    return doc


# ------------------------------------------------------------------------------------------------ the panel
def insider_quarters(doc):
    out = {}
    for q in (doc or {}).get("quarterly") or []:
        try:
            out[q[0]] = (float(q[1] or 0), float(q[2] or 0), int(q[5] or 0), int(q[6] or 0))
        except (TypeError, ValueError, IndexError):
            continue
    return out


def quarter_end(qk):
    y, q = int(qk[:4]), int(qk[-1])
    return A.month_end("%04d-%02d-01" % (y, q * 3))


def insider_signal(iq, day, mcap):
    """Buying less selling over the two newest quarters that ended at least a month before `day`, per market value."""
    if not iq or not mcap or day < "2006-06-30":
        return None
    keys = sorted(k for k in iq if quarter_end(k) <= A.shift(day, -1))[-2:]
    if not keys:
        return 0.0
    b = sum(iq[k][0] for k in keys)
    s = sum(iq[k][1] for k in keys)
    return (b - s) / mcap * 1e4      # basis points of market value


def forward(closes, d, n, last_day):
    """Return over n months from month end d; a stock whose prices stop within the window (taken over, failed)
    is counted at its last close."""
    a = closes.get(d)
    if not a:
        return None
    e = A.shift(d, n)
    b = closes.get(e)
    if b:
        return b / a - 1
    if last_day and d < last_day <= e:
        lm = A.month_end(last_day)
        b = closes.get(lm) or closes.get(A.shift(lm, -1))
        return None if not b else b / a - 1
    return None


def stock_rows(t, pm, mc, fs, earn, iq, sector, days, at):
    """One company's signals and forward returns for each month end it was in the index."""
    # only finished months: the running month's close would count a part-month as a whole one
    m = [x for x in pm.get("m") or [] if days and x[0] <= days[-1]]
    if len(m) < 14:
        return {}
    closes = {x[0]: x[1] for x in m}
    vols = {x[0]: x[2] for x in m}
    series = S.Series([(x[0], x[1]) for x in m])
    mcaps = {x[0]: x[1] for x in (mc or {}).get("m") or []}
    years = (fs or {}).get("years") or []
    reports = S.clean_reports(earn)
    # a company whose prices stopped (taken over, failed) counts at its last close; a live one waits for full windows
    last_day = pm.get("last_day") if pm.get("dead") else None
    out = {}
    for d in days:
        if t not in at(d) or d not in closes:
            continue
        sig = {}
        mo = S.ret(series, A.shift(d, -12), A.shift(d, -1), max_gap=5)
        sig["mom"] = mo
        v = vols.get(d)
        sig["lowvol"] = -v if v else None
        mcap = mcaps.get(d)
        f = S.fundamentals_at(years, d, mcap, sector)
        sig["ey"], sig["bp"], sig["gpa"], sig["roa"] = f.get("ey"), f.get("bp"), f.get("gpa"), f.get("roa")
        sig["accr"] = None if f.get("accruals") is None else -f["accruals"]
        sig["fscore"] = f.get("piotroski")
        sig["altman"], sig["beneish"] = f.get("altman_z"), f.get("beneish_m")
        sig["fweak"] = f.get("piotroski")
        dr = S.drift(reports, d)
        sig["drift"] = None if dr is None else dr["score"]
        sig["insider"] = insider_signal(iq, d, mcap)
        out[d] = {"sig": sig, "f1": forward(closes, d, 1, last_day), "f3": forward(closes, d, 3, last_day),
                  "f12": forward(closes, d, 12, last_day)}
    return out


# ------------------------------------------------------------------------------------------------ cross-asset
def bank_series(client, sym):
    held = get_json(client, AR_BANK + urllib.parse.quote(sym, safe="") + ".json.gz")
    if not held:
        return [], None
    rows = []
    for x in held.get("rows") or []:
        try:
            rows.append((x[0][:10], float(x[1])))
        except (TypeError, ValueError, IndexError):
            continue
    rows.sort()
    return rows, held.get("basis")


def build_assets(client, fred, log, until):
    ys = {}
    for sid in ("DGS2", "DGS10", "DGS20", "DGS30"):
        try:
            ys[sid] = fred_monthly(fred, sid, "1985-01-01")
        except Exception as e:  # noqa: BLE001
            log.append("FRED %s: %s" % (sid, type(e).__name__))
    tri = {}
    out, notes = [], []
    raw = {}

    def load(sym):
        return sym, bank_series(client, sym)
    syms = set(s for s, _, _, _ in U.ASSETS) | set(b for _, _, _, b in U.ASSETS if b and ":" not in b) | set(p for _, p, _ in U.CURRENCIES)
    with ThreadPoolExecutor(16) as ex:
        for sym, got in ex.map(load, sorted(syms)):
            raw[sym] = got
    for sym, name, cls, back in U.ASSETS:
        rows, basis = raw.get(sym, ([], None))
        m = A.to_monthly(rows, "1985-01-01", until)
        if sym in U.FROM:
            m = [x for x in m if x[0] >= U.FROM[sym]]
        carried = None
        if back:
            if back.startswith("yield:"):
                _, sid, yrs = back.split(":")
                bf = A.bond_from_yields(ys.get(sid) or [], float(yrs))
            elif back.startswith("fred:"):
                sid = back[5:]
                if sid not in tri:
                    try:
                        tri[sid] = fred_monthly(fred, sid, "1985-01-01")
                    except Exception as e:  # noqa: BLE001
                        log.append("FRED %s: %s" % (sid, type(e).__name__))
                        tri[sid] = []
                bf = tri[sid]
            else:
                bf = A.to_monthly(raw.get(back, ([], None))[0], "1985-01-01", until)
            m, carried = A.splice(m, bf)
        if len(m) < 40:
            notes.append("%s: too little history" % sym)
            continue
        out.append(A.Asset(sym, name, cls, m, basis or ("price" if sym in U.PRICE_ONLY else "total return"), carried))
    for code, pair, name in U.CURRENCIES:
        rows, _ = raw.get(pair, ([], None))
        if not rows:
            continue
        if not (pair.endswith("USD") and not pair.startswith("USD")):
            rows = [(d, 1.0 / v) for d, v in rows]
        m = A.to_monthly(rows, "1985-01-01", until)
        if len(m) >= 40:
            out.append(A.Asset("FX:" + code, name + " vs the dollar", "Currencies", m, "price (no interest)"))
    return out, notes


def edge_verdicts(blend, a_rows, chosen, fund_record):
    """Does each method beat its own plain basket out of sample (2011 onward)? Plain words for the page."""
    out = {}
    late = (blend or {}).get("late") or {}
    al = (blend or {}).get("all") or {}
    ex, ir = late.get("avg_excess_m"), late.get("info_ratio")
    ok = ex is not None and ir is not None and ex > 0 and ir >= 0.2 and (al.get("avg_excess_m") or 0) > 0
    out["stocks"] = {"backed": bool(ok), "excess_m_late": ex, "info_ratio_late": ir,
                     "cagr_picks": al.get("cagr_picks"), "cagr_all": al.get("cagr_all"), "from": al.get("from"),
                     "text": ("The stock score beat the average S&P 500 member out of sample." if ok else
                              "The stock score has not beaten the average S&P 500 member out of sample (%s a year against %s since %s), "
                              "so the stock list is a screen to study, not a forecast."
                              % (pct(al.get("cagr_picks")), pct(al.get("cagr_all")), (al.get("from") or "")[:4]))}
    rows = (a_rows.get(chosen) or [[]])[0]
    p, b = A.record(rows, since="2011-01-01") or {}, A.record(rows, key="ew", since="2011-01-01") or {}
    ok = (p.get("sharpe") or -9) > (b.get("sharpe") or 9) and (p.get("months") or 0) >= 60
    out["assets"] = {"backed": bool(ok), "method": chosen, "sharpe_late": p.get("sharpe"), "basket_sharpe_late": b.get("sharpe"),
                     "cagr_late": p.get("cagr"), "basket_cagr_late": b.get("cagr"),
                     "max_dd_late": p.get("max_drawdown"), "basket_max_dd_late": b.get("max_drawdown"),
                     "text": ("The %s rule across asset classes beat holding all of them equally since 2011 on return for the risk "
                              "(Sharpe %s against %s)." if ok else
                              "The %s rule across asset classes did not beat holding all of them equally since 2011 "
                              "(Sharpe %s against %s).") % (chosen, p.get("sharpe"), b.get("sharpe"))}
    fr = fund_record or {}
    fa, fb = fr.get("all") or {}, fr.get("basket") or {}
    ok = (fa.get("sharpe") or -9) > (fb.get("sharpe") or 9)
    out["funds"] = {"backed": bool(ok), "sharpe": fa.get("sharpe"), "basket_sharpe": fb.get("sharpe"),
                    "cagr": fa.get("cagr"), "basket_cagr": fb.get("cagr"),
                    "text": ("The fund score beat holding every big fund equally (Sharpe %s against %s), on funds alive today only."
                             if ok else "The fund score did not beat holding every big fund equally (Sharpe %s against %s).")
                            % (fa.get("sharpe"), fb.get("sharpe"))}
    return out


def pct(x):
    return "n/a" if x is None else "%.1f%%" % (100 * x)


# ------------------------------------------------------------------------------------------------ the run
def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    fmp = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fred = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    if not fmp:
        raise RuntimeError("no FMP key")
    api = Fmp(fmp)
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    log = []
    state = get_json(client, STATE) or {}
    fill_budget = int(event.get("fill_seconds", 420))
    mode = event.get("mode") or "daily"

    # ---- who was in the index, month by month
    cons = api.get("sp500-constituent")
    changes = api.get("historical-sp500-constituent")
    now_members = [U.norm_ticker(c.get("symbol")) for c in cons if c.get("symbol")]
    at = U.membership(now_members, changes)
    last_me = A.shift(A.month_end(today), -1)
    days = []
    d = START
    while d <= last_me:
        days.append(d)
        d = A.shift(d, 1)
    every = sorted(U.ever_members(at, days + [today]))
    removed_names, removed_on = {}, {}
    for c in changes:
        rt = U.norm_ticker(c.get("removedTicker"))
        if rt:
            removed_names.setdefault(rt, set()).add(c.get("removedSecurity") or "")
            removed_on[rt] = max(removed_on.get(rt, ""), (c.get("date") or "")[:10])
    current = set(now_members)
    sectors = get_json(client, SECTORS) or {}
    if isinstance(sectors, dict) and isinstance(sectors.get("sectors"), dict):
        sectors = sectors["sectors"]
    if not isinstance(sectors, dict):
        sectors = {}

    names_now = {U.norm_ticker(c.get("symbol")): c.get("name") for c in cons if c.get("symbol")}
    sector_now = {U.norm_ticker(c.get("symbol")): c.get("sector") for c in cons if c.get("symbol")}
    fj = get_json(client, FUNDS) or {}
    fcols = fj.get("columns") or []
    funds = [dict(zip(fcols, r)) for r in fj.get("rows") or []]
    fund_list = sorted(f["t"] for f in funds if E.eligible(f, today))
    log.append("funds: %d of %d pass the scorecard's size and history bar" % (len(fund_list), len(funds)))

    # ---- fill and refresh the private banks (current members first, then funds, then former members)
    order = list(dict.fromkeys(sorted(current) + [t for t in fund_list if t not in current]
                               + [t for t in every if t not in current]))   # a fund ticker can also be a former member's
    fund_set = set(fund_list)
    stats = {"pm": {}, "mc": {}, "fs": {}, "id": 0}
    banks = {}

    def work(t):
        if time.time() - t0 > fill_budget:
            return t, None
        try:
            ident = None
            if t not in current or t in removed_names:
                ident = check_identity(client, api, t, removed_names, today) if t in removed_names else None
            pm, s1 = refresh_px(client, api, t, today, daily=t in current)
            pm = pm or {}
            if t in fund_set and t not in every:
                return t, {"pm": pm, "mc": {}, "fs": {}, "ident": None, "how": (s1, "fund", "fund"), "fund": True}
            mc, s2 = refresh_mc(client, api, t, today, pm.get("last_day")) if pm.get("m") else (None, "no prices")
            fs, s3_ = refresh_fs(client, api, t, today, dead=bool(pm.get("dead"))) if pm.get("m") else (None, "no prices")
            return t, {"pm": pm, "mc": mc or {}, "fs": fs or {}, "ident": ident, "how": (s1, s2, s3_)}
        except Exception as e:  # noqa: BLE001
            return t, {"error": type(e).__name__}
    with ThreadPoolExecutor(int(event.get("threads", 10))) as ex:
        for t, res in ex.map(work, order):
            if res is None:
                continue
            banks[t] = res
            for k, h in zip(("pm", "mc", "fs"), res.get("how") or ()):
                stats[k][h.split(" (")[0]] = stats[k].get(h.split(" (")[0], 0) + 1
    filled = len(banks)
    log.append("banks: %d of %d companies read in %.0fs, FMP calls %d" % (filled, len(order), time.time() - t0, api.calls))
    if mode == "fill" or filled < len(order):
        state.update({"engine": ENGINE, "version": VERSION, "fill": {"at": now.isoformat(timespec="seconds"), "read": filled,
                      "of": len(order), "stats": stats, "calls": api.calls}})
        put_json(client, STATE, state)
        if filled < len(order) and not event.get("publish_partial"):
            return {"ok": True, "mode": "fill", "read": filled, "of": len(order), "calls": api.calls, "stats": stats, "log": log}

    def sector_of(t):
        if sector_now.get(t):
            return sector_now[t]
        b = banks.get(t) or {}
        return ((b.get("ident") or {}).get("sector")) or (sectors.get(t) if isinstance(sectors.get(t), str) else None)

    # ---- earnings rows and insider quarters (other engines' banks, read only)
    def side(t):
        earn = (get_json(client, EARN_BANK + urllib.parse.quote(t, safe="") + ".json.gz") or {}).get("rows") or []
        ins = insider_quarters(get_json(client, INSIDER + t + ".json"))
        return t, earn, ins
    extra = {}
    with ThreadPoolExecutor(32) as ex:
        for t, earn, ins in ex.map(side, [t for t, b in banks.items() if not b.get("fund")]):
            extra[t] = (earn, ins)

    # ---- the monthly panel
    panel = {d: {} for d in days}
    coverage = {}
    dropped = []
    for t, b in banks.items():
        if b.get("error") or b.get("fund"):
            continue
        ident = b.get("ident")
        cut = None
        if ident and ident.get("same") is False:
            cut = removed_on.get(t)
            dropped.append(t)
        earn, ins = extra.get(t, ([], {}))
        rows = stock_rows(t, b["pm"], b["mc"], b["fs"], earn, ins, sector_of(t), days, at)
        for d, row in rows.items():
            if cut and d <= cut:
                continue          # the earlier company that used this ticker: its prices are not served
            panel[d][t] = row
    member_count, share_priced = {}, {}
    for d in days:
        mem = at(d)
        have = sum(1 for t in mem if t in panel[d])
        coverage[d[:4]] = max(coverage.get(d[:4], 0), have)
        member_count[d[:4]] = max(member_count.get(d[:4], 0), len(mem))
        if mem:
            share_priced[d[:4]] = min(share_priced.get(d[:4], 1.0), have / len(mem))
    gap_years = sorted(y for y, v in share_priced.items() if v < 0.9)
    surv_note = ("Prices are missing for some companies that later left the S&P 500 (often failures and takeovers), "
                 "so the record before %s leaves out part of the losers and reads better than it was. "
                 "Each year's share of members with prices is shown." % (str(int(gap_years[-1]) + 1) if gap_years else "1996")) \
        if gap_years else "Every member had prices in every year of the record."
    log.append("panel: %d months, %d with prices on the last month; %d former tickers dropped (now another company)"
               % (len(days), len(panel[days[-1]]) if days else 0, len(dropped)))

    # ---- each signal's record and the blend
    tests = {}
    for name in STOCK_SIGNALS:
        tests[name] = B.test_signal(panel, name)
    names = [n for n in STOCK_SIGNALS]
    blend_months, wlog = B.walk_forward(panel, names)
    blend = B.split_record(blend_months)
    weights = B.latest_weights(panel, names)
    vetoes = {k: B.veto_test(panel, k, fn) for k, (_, _, fn) in FLAGS.items()}

    # walk-forward blend scores by month (for the estimate of the next 12 months by score tenth)
    score_by_month = {}
    wmap = dict(wlog)
    for d in days:
        if d in wmap:
            score_by_month[d] = B.blend_scores(panel[d], wmap[d])
    deciles = B.decile_forward(panel, score_by_month, "f12")

    # ---- today's stock ranking
    mm = get_json(client, MARKET_MAP) or {}
    tiles = {U.norm_ticker(x.get("t")): x for x in (mm.get("tiles") or mm.get("stocks") or []) if isinstance(x, dict) and x.get("t")}
    today_rows = {}
    for t in current:
        b = banks.get(t)
        if not b or b.get("error") or not b["pm"].get("m"):
            continue
        earn, ins = extra.get(t, ([], {}))
        pm = b["pm"]
        series = S.Series([(x[0], x[1]) for x in pm["m"]] + [tuple(x) for x in pm.get("tail") or []])
        mcap = (tiles.get(t) or {}).get("mc") or ((b["mc"].get("m") or [[None, None]])[-1][1])
        sig = {"mom": S.ret(series, A.shift(last_me, -11), last_me, max_gap=5), "lowvol": None}
        v = S.vol(series, series.last())
        sig["lowvol"] = -v if v else None
        f = S.fundamentals_at(b["fs"].get("years") or [], today, mcap, sector_of(t))
        sig.update({"ey": f.get("ey"), "bp": f.get("bp"), "gpa": f.get("gpa"), "roa": f.get("roa"),
                    "accr": None if f.get("accruals") is None else -f["accruals"], "fscore": f.get("piotroski"),
                    "altman": f.get("altman_z"), "beneish": f.get("beneish_m"), "fweak": f.get("piotroski")})
        dr = S.drift(S.clean_reports(earn), today)
        sig["drift"] = None if dr is None else dr["score"]
        sig["insider"] = insider_signal(ins, today, mcap)
        today_rows[t] = {"sig": sig, "vol": v, "drift": dr, "mcap": mcap, "f": f}
    sc = B.blend_scores(today_rows, weights)
    ranked = sorted(sc.items(), key=lambda x: x[1], reverse=True)
    n = len(ranked)
    tbill = fred_monthly(fred, "DTB3", "1985-01-01") if fred else []
    cash_now = (tbill[-1][1] / 100.0) if tbill else 0.04
    stocks = []
    for i, (t, s) in enumerate(ranked):
        dec = min(10, int(10 * i / max(1, n)) + 1)
        est = deciles.get(dec) or {}
        row = today_rows[t]
        vol = row["vol"]
        flags = [k for k, (_, _, fn) in FLAGS.items() if row["sig"].get(k) is not None and fn(row["sig"][k])]
        exp = est.get("avg")
        rr = None if exp is None or not vol else (exp - cash_now) / vol
        stocks.append({"sym": t, "name": names_now.get(t), "sector": sector_of(t), "score": r4(s), "rank": i + 1, "tenth": dec,
                       "exp_12m": exp, "p10": est.get("p10"), "p90": est.get("p90"), "win": est.get("win"), "vol": r4(vol),
                       "ret_risk": r4(rr), "flags": flags, "mcap": row["mcap"],
                       "sig": {k: r4(v) if isinstance(v, float) else v for k, v in row["sig"].items()},
                       "drift": row["drift"]})
    # the picks: top tenth by the blend, no flag, best return for the risk first
    picks = sorted([x for x in stocks if x["tenth"] <= 2 and not x["flags"] and x["ret_risk"] is not None],
                   key=lambda x: x["ret_risk"], reverse=True)[:40]

    # ---- every asset class
    # the regime is read from values as first published where FRED keeps them, so no later revision leaks in
    # values as first published where FRED keeps them (ALFRED, from 2011); earlier months are today's revised values
    cf, regime_basis = [], "revised"
    try:
        cf = fred_monthly(fred, "CFNAIMA3", "1985-01-01")
    except Exception as e:  # noqa: BLE001
        log.append("FRED CFNAIMA3: %s" % type(e).__name__)
    try:
        first = dict(fred_monthly(fred, "CFNAIMA3", "1985-01-01", first_release=True))
        if first:
            cf = sorted({**dict(cf), **first}.items())
            regime_basis = "first release from %s, revised before" % min(first)[:7]
    except Exception as e:  # noqa: BLE001
        log.append("FRED CFNAIMA3 first release: %s" % type(e).__name__)
    try:
        cpi = fred_monthly(fred, "CPIAUCNS", "1985-01-01")
    except Exception as e:  # noqa: BLE001
        cpi = []
        log.append("FRED CPIAUCNS: %s" % type(e).__name__)
    log.append("regime inputs: activity index %d months (%s), prices %d months (not seasonally adjusted, rarely revised)"
               % (len(cf), regime_basis, len(cpi)))
    regimes = A.regime_series(cf, cpi)
    cash = A.cash_returns(tbill)
    assets, anotes = build_assets(client, fred, log, last_me)
    for a in assets:
        a.prepare(regimes, cash)
    a_rows = {}
    for meth in ("state", "mom", "trend"):
        rows, per = A.backtest(assets, regimes, cash, method=meth)
        a_rows[meth] = (rows, per)
    # the method used today is the one that did best before 2011 (picked on early years only)
    early_ir = {}
    for m, (rows, _) in a_rows.items():
        er = A.record([x for x in rows if x["d"] < "2011-01-01"]) or {}
        early_ir[m] = er.get("sharpe") or -9
    chosen = max(early_ir, key=early_ir.get)
    cur_day = last_me if last_me in regimes else (max(regimes) if regimes else last_me)
    asset_board = []
    for a in assets:
        day = a.days[-1]
        if A.months_between(day, last_me) > 1:
            continue
        s = A.score(a, regimes, cash, day) if day in regimes else None
        per = a_rows[chosen][1].get(a.sym) or []
        mv = A.method_value(a, regimes, cash, day, chosen)
        hold = A.trend_rule(a, cash)
        asset_board.append({"sym": a.sym, "name": a.name, "class": a.group, "basis": a.basis, "carried_to": a.carried,
                            "exp_12m": r4(s["exp"]) if s else None, "vol": r4(s["vol"]) if s else None,
                            "score": r4(s["score"]) if s else None, "sortino": r4(s.get("sortino")) if s else None,
                            "win": r4(s["win"]) if s and s.get("win") is not None else None,
                            "p10": r4(s.get("p10")) if s else None, "p90": r4(s.get("p90")) if s else None,
                            "same_months": s["same_n"] if s else None, "trend_up": s["trend_up"] if s else None,
                            "mom12": r4(a.mom12(day)), "method_score": r4(mv), "picked_months": len(per),
                            "picked_hit": r4(sum(1 for x in per if x > 0) / len(per)) if per else None,
                            "picked_avg": r4(sum(per) / len(per)) if per else None, "picked_worst": r4(min(per)) if per else None,
                            "trend_rule": strip_curve(A.record(hold)), "hold": strip_curve(A.record(hold, key="hold"))})
    spx = [x for x in asset_board if x["sym"] == "SPY"]
    # ranked by the method chosen on 1996-2010 (the one with a clean record since 2011); the top TOP_N with a value
    # above zero are what that method holds now
    rest = sorted([x for x in asset_board if x["sym"] != "SPY"],
                  key=lambda x: -(x["method_score"] if x["method_score"] is not None else -9))
    held = sorted([x for x in asset_board if x["method_score"] is not None], key=lambda x: -x["method_score"])[:A.TOP_N]
    held = {x["sym"] for x in held if x["method_score"] > 0}
    for x in asset_board:
        x["held_now"] = x["sym"] in held
    asset_board = spx + rest
    regime_now = regimes.get(cur_day)
    rot_assets = [a for a in assets if a.sym in U.SECTORS]
    rot_rows = A.rotation_backtest(rot_assets, regimes)
    reg_table = A.regime_table([a for a in assets], regimes)
    # factors by regime from the stock tests (top fifth less all members, per month)
    fac_regime = {}
    for name in STOCK_SIGNALS:
        cell = {}
        for d in days:
            m = B.one_month(B.month_rows(panel[d], name, "f1"))
            rg = regimes.get(d)
            if m and rg:
                cell.setdefault(rg, []).append(m["ex"])
        fac_regime[name] = {rg: {"avg_m": r4(B.mean(xs)), "hit": r4(sum(1 for x in xs if x > 0) / len(xs)), "n": len(xs)} for rg, xs in cell.items()}

    # ---- funds
    etf = {"rows": [], "record": None}
    try:
        fseries = {}
        for t in fund_list:
            b = banks.get(t)
            if b and not b.get("error") and (b["pm"].get("m") or []):
                fseries[t] = [(x[0], x[1]) for x in b["pm"]["m"] if x[0] <= last_me]

        def hold(t):
            fd = get_json(client, FUND_DOC + urllib.parse.quote(t, safe="") + ".json") or {}
            h = fd.get("holdings") or {}
            cols = h.get("columns") or []
            if "ticker" not in cols or "weight_pct" not in cols:
                return t, None
            it, iw = cols.index("ticker"), cols.index("weight_pct")
            out = {}
            for r in h.get("rows") or []:
                try:
                    if r[it]:
                        out[U.norm_ticker(r[it])] = float(r[iw] or 0)
                except (TypeError, ValueError, IndexError):
                    continue
            return t, out
        holdings = {}
        with ThreadPoolExecutor(32) as ex:
            for t, h in ex.map(hold, list(fseries)):
                if h:
                    holdings[t] = h
        etf["rows"] = E.scorecard(funds, fseries, holdings, current, regimes, cash, cash_now, last_me, today)
        big = {t: m for t, m in fseries.items() if any(f["t"] == t and (f.get("aum") or 0) >= 3e9 for f in funds)}
        frows = E.backtest(big, regimes, cash)
        etf["record"] = {"all": strip_curve(A.record(frows)), "basket": strip_curve(A.record(frows, key="ew")),
                         "curve": (A.record(frows) or {}).get("curve"), "basket_curve": (A.record(frows, key="ew") or {}).get("curve"),
                         "years": A.years_table(frows), "funds_tested": len(big),
                         "note": "Tested only on funds alive today with at least $3bn, so the record flatters the funds: closed funds are missing."}
        etf["count"] = len(etf["rows"])
        etf["with_holdings"] = len(holdings)
    except Exception as e:  # noqa: BLE001
        etf["error"] = type(e).__name__
        log.append("fund scorecard: %s %s" % (type(e).__name__, str(e)[:120]))

    # ---- which methods have a record that earns a place: each one against its own plain basket, 2011 onward
    edge = edge_verdicts(blend, a_rows, chosen, etf.get("record"))

    # ---- one list across every class (estimates of the next 12 months over cash, divided by volatility)
    ideas = []
    for x in picks[:25]:
        ideas.append({"sym": x["sym"], "name": x["name"], "class": "US stock", "exp_12m": x["exp_12m"], "vol": x["vol"],
                      "score": x["ret_risk"], "win": x["win"], "p10": x["p10"], "p90": x["p90"],
                      "backed": edge["stocks"]["backed"],
                      "how": "blended stock score, tenth %d: average next 12 months of that tenth since %s" % (x["tenth"], START[:4])})
    # an estimate from fewer than MIN_SAME months like today (overlapping 12-month windows, so two years of months is
    # about two real outcomes) stays on its own board but is not ranked here, and volatility under VOL_FLOOR counts as
    # VOL_FLOOR, so a cash-like fund or a new coin cannot top the list on a tiny sample or tiny swings
    short = []
    for x in asset_board:
        if x["score"] is not None and x["exp_12m"] is not None:
            if (x["same_months"] or 0) < MIN_SAME:
                short.append(x["sym"])
                continue
            ideas.append({"sym": x["sym"], "name": x["name"], "class": x["class"], "exp_12m": r4((x["exp_12m"] or 0) + cash_now),
                          "vol": x["vol"], "score": r4(x["exp_12m"] / max(x["vol"] or 0, VOL_FLOOR)),
                          "win": x["win"], "p10": None if x["p10"] is None else r4(x["p10"] + cash_now),
                          "p90": None if x["p90"] is None else r4(x["p90"] + cash_now),
                          "backed": bool(edge["assets"]["backed"] and x.get("held_now")),
                          "how": "same regime and trend in earlier months (%d months)%s"
                                 % (x["same_months"] or 0, "; held now by the %s rule" % chosen if x.get("held_now") else "")})
    on_board = {x["sym"] for x in asset_board}
    for x in (etf.get("rows") or [])[:25]:
        if x.get("score") is not None and x["sym"] not in on_board and x.get("exp_12m") is not None:
            if (x.get("same_months") or 0) < MIN_SAME:
                short.append(x["sym"])
                continue
            fs = (x["exp_12m"] - cash_now) / max(x.get("vol") or 0, VOL_FLOOR)
            ideas.append({"sym": x["sym"], "name": x.get("name"), "class": "Fund", "exp_12m": x.get("exp_12m"), "vol": x.get("vol"),
                          "score": r4(fs), "win": x.get("win"), "p10": None, "p90": None, "backed": edge["funds"]["backed"],
                          "how": "fund scorecard, returns already after its fee (%d months like today)" % x["same_months"]})
    seen = set()
    uniq = []
    # ideas whose method beat its own basket since 2011 come first, then the rest, each by return for the risk
    for x in sorted(ideas, key=lambda x: (not x.get("backed"), -(x["score"] if x["score"] is not None else -9))):
        if x["sym"] in seen:
            continue
        seen.add(x["sym"])
        uniq.append(x)
    spy_idea = [x for x in uniq if x["sym"] == "SPY"]
    uniq = spy_idea + [x for x in uniq if x["sym"] != "SPY"]

    # ---- live log (graded as months pass)
    live = get_json(client, LIVE) or {"days": []}
    live["days"] = [x for x in live.get("days") or [] if x.get("day") != today][-500:]
    live["days"].append({"day": today, "stocks": [x["sym"] for x in picks[:20]],
                         "assets": [x["sym"] for x in asset_board if x.get("held_now")]})

    rec_doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "blend": blend, "signals": tests, "assets": {m: {"all": A.record(r[0]), "late": A.record(r[0], since="2011-01-01"),
                                                         "basket": A.record(r[0], key="ew"), "years": A.years_table(r[0])}
                                                     for m, r in a_rows.items()},
        "rotation": {"all": A.record(rot_rows), "basket": A.record(rot_rows, key="ew"), "years": A.years_table(rot_rows)},
        "weights_history": wlog[-240:],
    }
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": today,
        "month_end": last_me, "source": SOURCE,
        "honesty": [
            "Every number here is a test on past data or an estimate from it. No pick is certain: the record beside each one shows how often it worked and how badly it failed.",
            "Stocks are tested only on companies in the S&P 500 at each month end since 1996, former members included; a company whose prices stop (taken over, failed) counts at its last close.",
            "Yearly reports are used from their filing day, or 120 days after the year closed when no filing day is known.",
            "The blended stock score learns its weights only from months already finished, so every blended month is out of sample.",
            "The cross-asset method was chosen on 1996-2010 only; 2011 onward is a clean test.",
            "Currencies and coins are prices only, without the interest a holder would earn or pay.",
            surv_note,
        ],
        "regime": {"now": regime_now, "basis": regime_basis, "meaning": A.REGIME_NOTE.get(regime_now), "detail": A.regime_detail(cf, cpi, cur_day) if cf and cpi else None,
                   "history": [[d, r] for d, r in sorted(regimes.items()) if "1995-12-31" <= d <= cur_day],
                   "assets": reg_table, "factors": fac_regime, "notes": A.REGIME_NOTE},
        "cash_rate": cash_now,
        "edge": edge,
        "ideas": uniq[:60],
        "ideas_rule": {"min_same_months": MIN_SAME, "vol_floor": VOL_FLOOR, "left_out": short,
                       "text": "Assets and funds with fewer than %d earlier months like today are left off this list (they stay on "
                               "their own boards), and volatility under %d%% counts as %d%% here." % (MIN_SAME, VOL_FLOOR * 100, VOL_FLOOR * 100)},
        "stocks": {"picks": picks, "count": len(stocks), "top": stocks[:120], "weights": weights,
                   "deciles": deciles, "signals": {k: {"name": v[0], "what": v[1], "record": strip_curve(tests[k])} for k, v in STOCK_SIGNALS.items()},
                   "blend": strip_curve(blend), "blend_curve": (blend.get("all") or {}).get("curve"),
                   "vetoes": {k: dict(v or {}, name=FLAGS[k][0], what=FLAGS[k][1]) for k, v in vetoes.items()},
                   "coverage": {"members_by_year": member_count, "with_prices_by_year": coverage, "share_priced_by_year": {k: r4(v) for k, v in share_priced.items()},
                                "years_short_of_prices": gap_years, "note": surv_note, "dropped_reused_tickers": dropped}},
        "assets": {"board": asset_board, "method": chosen, "early_sharpe": early_ir,
                   "record": {m: strip_curve(A.record(r[0])) for m, r in a_rows.items()},
                   "late": {m: strip_curve(A.record(r[0], since="2011-01-01")) for m, r in a_rows.items()},
                   "basket": strip_curve(A.record(a_rows[chosen][0], key="ew")),
                   "curve": (A.record(a_rows[chosen][0]) or {}).get("curve"), "basket_curve": (A.record(a_rows[chosen][0], key="ew") or {}).get("curve"),
                   "years": A.years_table(a_rows[chosen][0]), "notes": anotes},
        "rotation": {"record": strip_curve(A.record(rot_rows)), "basket": strip_curve(A.record(rot_rows, key="ew")),
                     "years": A.years_table(rot_rows), "picks_now": None},
        "funds": etf,
        "log": log,
    }
    if regime_now and rot_assets:
        best = []
        for a in rot_assets:
            past = [a.r.get(A.shift(p, 1)) for p, r in regimes.items() if r == regime_now and A.shift(p, 1) <= cur_day]
            past = [x for x in past if x is not None]
            if len(past) >= 12:
                best.append((sum(past) / len(past), a.sym, a.name, len(past)))
        best.sort(reverse=True)
        doc["rotation"]["picks_now"] = [{"sym": s, "name": nm, "avg_m": r4(v), "months": k} for v, s, nm, k in best]

    put_json(client, DOC, doc, max_age=600)
    put_json(client, RECORD, rec_doc, max_age=3600)
    put_json(client, IDEAS, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"], "as_of": today,
                             "cash_rate": cash_now, "regime": regime_now,
                             "columns_note": "exp_12m = estimated return over the next 12 months (cash included); vol = yearly volatility; "
                                             "score = (exp_12m - cash) / vol for stocks, (exp_12m - cash) / max(vol, 5%) for funds, "
                                             "expected return over cash / max(vol, 5%) for assets; assets and funds with fewer than 24 earlier "
                                             "months like today are not listed (see left_out)",
                             "left_out": short,
                             "backed_note": "backed = the method behind the idea beat its own plain basket from 2011 on (out of sample); "
                                            "ideas that are not backed are shown for reference only",
                             "edge": edge, "ideas": uniq, "stocks": picks, "assets": asset_board}, max_age=600)
    put_json(client, LIVE, live, max_age=3600)
    state.update({"engine": ENGINE, "version": VERSION, "at": now.isoformat(timespec="seconds"), "calls": api.calls,
                  "seconds": round(time.time() - t0, 1), "stats": stats, "log": log})
    put_json(client, STATE, state)
    return {"ok": True, "picks": len(picks), "assets": len(asset_board), "funds": len(etf.get("rows") or []), "regime": regime_now,
            "calls": api.calls, "seconds": round(time.time() - t0, 1), "log": log}


def lambda_handler(event, context=None):
    chain_guard.begin(event, context)
    return run(event if isinstance(event, dict) else {})
