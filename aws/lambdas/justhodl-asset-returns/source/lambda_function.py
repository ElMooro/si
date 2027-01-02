"""justhodl-asset-returns -- cross-asset returns monitor and the currency matrix.

Two screens professional platforms keep on their front page and JustHodl did not have:
  * a returns board for every asset class (US stocks, styles, sectors, world stocks, bonds, commodities, real estate,
    the dollar, crypto) over 1 day to 10 years, with distance from the 52-week high, the 200-day average and volatility,
    plus a calendar-year table since 1996 that ranks the asset classes year by year (Bloomberg TRAY and MRR, the
    returns grids in Koyfin's market dashboards);
  * a currency matrix: today's cross rate for every pair of the most traded currencies, how much each moved against
    each other over 1 day to 1 year, and a ranking of every currency by its average move against all the others
    (Bloomberg WCRS, FXC and the cross-rate grid).

Source: Financial Modeling Prep daily closes, banked privately (asset-returns-bank/<symbol>.json.gz: `rows` = what the
engines read, `px` = the plain split-adjusted closes, `pay` = the payouts in today's shares). A fund's dividends are
put back in here, from Sharadar's payout list (ar_pay): FMP's ready-made adjusted closes scale the payouts before some
splits wrongly. An index, a future, a coin or a currency is a price (each row says which).
A row older than its fund is carried back with the index or future it follows, and the years carried that way are named.
Writes data/asset-returns.json, data/asset-returns/history.json (month-end closes since 1995 and the change from a year
before), data/fx-matrix.json and data/fx-matrix/history.json. No signal is logged: these are descriptive screens.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import ar_core as A
import ar_pay as P
import ar_risk as R
import ar_universe as U
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-asset-returns"
VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/asset-returns.json"
DOC_HIST = "data/asset-returns/history.json"
FX = "data/fx-matrix.json"
FX_HIST = "data/fx-matrix/history.json"
STATE = "data/asset-returns/_state.json"
RISK = "data/asset-risk.json"
RISK_HIST = "data/asset-risk/history.json"
BANK = "asset-returns-bank/"
UA = "JustHodl-AssetReturns/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
STALE_DAYS = 10
FX_PERIODS = ["1d", "1w", "1m", "3m", "ytd", "1y", "3y", "5y"]
SOURCE = {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
          "note": "Daily closes. Funds with dividends reinvested, each payout counted once from Sharadar's payout list."}


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def bank_key(sym):
    return BANK + urllib.parse.quote(sym, safe="") + ".json.gz"


FX_PAIRS = {pair for _, pair, _, _ in U.CURRENCIES}


def price_only(sym):
    return sym in U.PRICE_ONLY or sym.startswith("^") or sym in FX_PAIRS


def fmp_rows(key, sym, since, to=None, adjusted=False):
    path = "dividend-adjusted" if adjusted else "light"
    url = "https://financialmodelingprep.com/stable/historical-price-eod/%s?symbol=%s&from=%s%s&apikey=%s" % (
        path, urllib.parse.quote(sym), since, ("&to=" + to) if to else "", urllib.parse.quote(key))
    data = http_json(url)
    if not isinstance(data, list):
        return []
    if adjusted:
        return A.clean([(x.get("date"), x.get("adjClose", x.get("close"))) for x in data if isinstance(x, dict)])
    return A.clean([(x.get("date"), x.get("price", x.get("close"))) for x in data if isinstance(x, dict)])


def full_history(key, sym, adjusted):
    rows = []
    for a, b in WINDOWS:
        rows += fmp_rows(key, sym, a, b, adjusted)
    return A.clean(rows)


def payout_book(client, funds):
    """({fund: {"pay": [(day, value)], "splits": [(day, ratio)]}}, day of the last whole load) from the private Sharadar bank"""
    doc = get_json(client, "sharadar-bank/actions.json.gz") or {}
    marks = (get_json(client, "sharadar-bank/_state.json") or {}).get("history") or {}
    loaded = str((marks.get("actions") or {}).get("at") or "")[:10]
    book = {}
    for x in doc.get("rows") or []:
        if x[2] in funds and isinstance(x[4], (int, float)) and x[4] > 0:
            b = book.setdefault(x[2], {"pay": [], "splits": []})
            if x[1] in ("dividend", "spinoffdividend"):
                b["pay"].append((x[0], x[4]))
            elif x[1] == "split":
                b["splits"].append((x[0], x[4]))
    return book, loaded


def fmp_list(key, path, sym):
    d = http_json("https://financialmodelingprep.com/stable/%s?symbol=%s&limit=1000&apikey=%s" % (path, urllib.parse.quote(sym), urllib.parse.quote(key)))
    return [x for x in d if isinstance(x, dict) and x.get("date")] if isinstance(d, list) else []


def refresh_fund(client, key, sym, today, book, loaded):
    """(sym, series, basis, note) of a fund: plain closes kept up to date, asked whole again when a split re-based them, and the
    payouts put back in on every run"""
    held = get_json(client, bank_key(sym)) or {}
    px, old = A.clean(held.get("px")), A.clean(held.get("rows"))
    try:
        note = "fmp"
        new = fmp_rows(key, sym, P.recent(px[-1][0])) if px else []
        if not px or (new and not P.same(px, new)):
            fresh = full_history(key, sym, False)
            note = "history asked again (a split re-based it)" if px else "fmp (first fill)"
            if not fresh:
                return sym, old, held.get("basis"), "kept the bank (no closes served)"
            px = fresh
        else:
            px = sorted({**dict(px), **dict(new)}.items())
        mine = book.get(sym) or {"pay": [], "splits": []}
        cut = {str(x["date"])[:10]: x["numerator"] / x["denominator"] for x in fmp_list(key, "splits", sym) if x.get("numerator") and x.get("denominator")}
        cut.update(mine["splits"])
        pay = P.payouts(sym, mine["pay"], [(str(x["date"])[:10], x.get("dividend")) for x in fmp_list(key, "dividends", sym)], sorted(cut.items()), loaded or today[:10])
        if len(pay) < .8 * len(held.get("pay") or []):               # a payout list that came short is not allowed to change the past
            pay, note = dict((d, v) for d, v in held["pay"]), note + ", payouts kept from the last run"
    except Exception as e:  # noqa: BLE001
        return sym, old, held.get("basis"), "kept the bank (%s)" % type(e).__name__
    rows = P.line(px, pay)
    put_json(client, bank_key(sym), {"sym": sym, "rows": [[d, round(v, 6)] for d, v in rows], "px": px, "pay": sorted(pay.items()), "basis": "total return", "at": today}, gz=True)
    return sym, rows, "total return", note


def refresh(client, key, sym, today):
    """(sym, series, basis, note) of an index, a future, a coin or a currency: a price. (A fund goes through refresh_fund.)"""
    held = get_json(client, bank_key(sym))
    rows = A.clean(held.get("rows")) if isinstance(held, dict) else []
    basis = held.get("basis") if isinstance(held, dict) else None
    try:
        if rows and basis:
            adj = basis == "total return"
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat(), adjusted=adj)
            have = dict(rows)
            off = [d for d, v in new if d in have and abs(v / have[d] - 1) > 0.002]
            if off:
                fresh = full_history(key, sym, adj)
                if fresh:
                    put_json(client, bank_key(sym), {"sym": sym, "rows": fresh, "basis": basis, "at": today}, gz=True)
                    return sym, fresh, basis, "history asked again (the series was re-based)"
            merged = dict(rows)
            merged.update(dict(new))
            series = sorted(merged.items())
            if new:
                put_json(client, bank_key(sym), {"sym": sym, "rows": series, "basis": basis, "at": today}, gz=True)
            return sym, series, basis, "fmp"
        series = full_history(key, sym, False)
        basis = "price" if series else None
    except Exception as e:  # noqa: BLE001
        return sym, rows, basis, "kept the bank (%s)" % type(e).__name__
    if not series:
        return sym, rows, basis, "not served"
    put_json(client, bank_key(sym), {"sym": sym, "rows": series, "basis": basis, "at": today}, gz=True)
    return sym, series, basis, "fmp (first fill)"


def r(x, k=2):
    return None if x is None else round(x, k)


def asset_row(sym, name, group, s, basis, newest, carried_to=None, backfill=None):
    last_d = s[-1][0]
    stale = (date.fromisoformat(newest) - date.fromisoformat(last_d)).days > STALE_DAYS
    return {"sym": sym, "name": name, "group": group, "basis": basis, "date": last_d, "last": r(s[-1][1], 4), "stale": stale,
            "ret": A.period_returns(s), "from_high": A.from_high(s), "vs200": A.vs_average(s, 200), "vol": A.ann_vol(s),
            "from": s[0][0], "carried_to": carried_to, "carried_with": backfill if carried_to else None,
            "spark": [r(v, 4) for _, v in s[-130:]]}


def build_assets(series, bases, today):
    newest = max(s[-1][0] for s in series.values() if s)
    rows, hist, spliced = [], {}, {}
    for sym, name, group, back in U.ASSETS:
        s = series.get(sym) or []
        if len(s) < 30:
            continue
        carried = None
        if back and series.get(back):
            s2, carried = A.splice(s, series[back])
            if carried:
                spliced[sym] = (s2, carried)
        long = spliced.get(sym, (s, None))[0]
        rows.append(asset_row(sym, name, group, s, bases.get(sym), newest, carried, back))
        me = A.month_ends(long)
        hist[sym] = {"name": name, "basis": bases.get(sym), "carried_to": carried[:7] if carried else None,
                     "m": [[m, r(v, 4)] for m, v in me], "yc": [[m, v] for m, v in A.year_change(me)],
                     "max_dd": A.max_drawdown(me) if me else None}
    # the calendar-year table: one long line per asset class, ranked year by year
    year_now = int(newest[:4])
    years = list(range(1996, year_now + 1))
    quilt = []
    for sym in U.QUILT:
        s = series.get(sym)
        if not s:
            continue
        long, carried = spliced.get(sym, (s, None))
        name = next(a[1] for a in U.ASSETS if a[0] == sym)
        yr = A.year_returns(long, first=max(1996, U.QUILT_FROM.get(sym, 1996)), last=year_now)
        quilt.append({"sym": sym, "name": name, "carried_to": carried[:4] if carried else None,
                      "with": next(a[3] for a in U.ASSETS if a[0] == sym) if carried else None,
                      "years": {str(y): v for y, v in yr.items()},
                      "ann": _annualised(long, years[0])})
    ranks = {}
    for y in years:
        vals = sorted([(q["years"].get(str(y)), q["sym"]) for q in quilt if q["years"].get(str(y)) is not None], reverse=True)
        ranks[str(y)] = [s for _, s in vals]
    # S&P 500 first, then strongest over a year (the asked "leaders first")
    spx = [x for x in rows if x["sym"] == "SPY"]
    rest = sorted([x for x in rows if x["sym"] != "SPY"], key=lambda x: -(x["ret"].get("1y") if x["ret"].get("1y") is not None else -1e9))
    order = spx + rest
    groups = []
    for _, _, g, _ in U.ASSETS:
        if g not in groups:
            groups.append(g)
    best = {}
    for p, _ in A.PERIODS:
        have = [x for x in rows if x["ret"].get(p) is not None and not x["stale"] and x["group"] != "Volatility"]
        have.sort(key=lambda x: -x["ret"][p])
        best[p] = {"top": [[x["sym"], x["ret"][p]] for x in have[:5]], "bottom": [[x["sym"], x["ret"][p]] for x in have[-5:][::-1]]}
    stocks_as_of = (series.get("SPY") or [[newest]])[-1][0]
    doc = {"engine": ENGINE, "version": VERSION, "generated": today, "as_of": newest, "stocks_as_of": stocks_as_of, "source": SOURCE,
           "periods": [{"id": p, "label": l} for p, l in A.PERIODS], "groups": groups,
           "assets": order, "leaders": best,
           "quilt": {"years": [str(y) for y in years], "rows": quilt, "ranks": ranks,
                     "note": "Calendar-year return; the current year is year to date. Funds count their dividends; "
                             "years before a fund existed follow the index or future named beside it. Bitcoin is ranked from 2014, as its earlier prices come from very thin markets."},
           "notes": ["1 day to 1 year are plain changes; 3, 5 and 10 years are yearly rates (annualised).",
                     "From high is the distance below the highest close of the last 52 weeks; vs 200-day is the gap to the 200-day average.",
                     "Volatility is the yearly rate from the last 252 daily moves."]}
    return doc, {"engine": ENGINE, "generated": today, "as_of": newest, "series": hist}


def _annualised(long, first_year):
    a = A.value_at(long, "%d-12-31" % (first_year - 1))
    if not a or not long:
        return None
    yrs = (date.fromisoformat(long[-1][0]) - date.fromisoformat(a[0])).days / 365.25
    if yrs < 3:
        return None
    return {"since": a[0][:4], "pct": round(((long[-1][1] / a[1]) ** (1 / yrs) - 1) * 100, 2)}


def build_risk(series, bases, today):
    """drawdowns and risk against return for every asset (data/asset-risk.json), the weekly drawdown line of each since
    1996 (data/asset-risk/history.json), and for the S&P 500 every decline of 10% or more and how its daily moves spread."""
    newest = max(s[-1][0] for s in series.values() if s)
    rows, lines = [], {}
    spx_long = None
    for sym, name, group, back in U.ASSETS:
        s = series.get(sym) or []
        if len(s) < 30 or group == "Volatility":
            continue
        long, carried = s, None
        if back and series.get(back):
            long, carried = A.splice(s, series[back])
        since = "%d-01-01" % max(1996, U.QUILT_FROM.get(sym, 1996))
        sm = R.summary(long, since=since)
        if not sm:
            continue
        stale = (date.fromisoformat(newest) - date.fromisoformat(s[-1][0])).days > STALE_DAYS
        rows.append({"sym": sym, "name": name, "group": group, "basis": bases.get(sym), "date": s[-1][0], "stale": stale,
                     "from": long[0][0], "carried_to": carried, "carried_with": back if carried else None, "dd": sm,
                     "risk": {k: R.window_risk(long, y) for k, y in (("1y", 1), ("3y", 3), ("5y", 5), ("10y", 10))}})
        lines[sym] = (name, R.weekly(R.underwater(long, since=since)))
        if sym == "SPY":
            spx_long = long
    spx = [x for x in rows if x["sym"] == "SPY"]
    rest = sorted([x for x in rows if x["sym"] != "SPY"], key=lambda x: x["dd"]["now"], reverse=True)
    spx_block = None
    if spx_long:
        spx_block = {"declines": R.declines(spx_long, 10.0), "moves": R.move_profile(spx_long),
                     "note": "The S&P 500 with dividends reinvested (SPY total return; the index itself before the fund's history). "
                             "A decline runs from a high to the lowest close before the next new high; 10% or more is usually called a correction, 20% or more a bear market."}
    doc = {"engine": ENGINE, "version": VERSION, "generated": today, "as_of": newest, "stocks_as_of": (series.get("SPY") or [[newest]])[-1][0],
           "source": SOURCE, "assets": spx + rest, "spx": spx_block,
           "notes": ["Drawdown is the last close against the highest close before it; the high counts the whole history the bank holds.",
                     "Worst since 1996 is the deepest drawdown measured on daily closes from 1996 on (Bitcoin from 2014), with the day it began, the low and the day the high was regained.",
                     "Return and volatility are yearly rates over the window; return per unit of swing is the return divided by the volatility (no cash rate taken off).",
                     "Funds count their dividends; years before a fund existed follow the index or future named beside it."]}
    # one week calendar for every line (the Monday of each week), each line a start position and its values
    wk = lambda d: (date.fromisoformat(d) - timedelta(days=date.fromisoformat(d).weekday())).isoformat()
    weeks = sorted({wk(d) for _, pts in lines.values() for d, _ in pts})
    at = {w: i for i, w in enumerate(weeks)}
    packed = {}
    for sym, (name, pts) in lines.items():
        if not pts:
            continue
        i0 = at[wk(pts[0][0])]
        vals = [None] * (at[wk(pts[-1][0])] - i0 + 1)
        for d, v in pts:
            vals[at[wk(d)] - i0] = round(v, 1)
        packed[sym] = {"name": name, "i0": i0, "v": vals}
    hist = {"engine": ENGINE, "generated": today, "as_of": newest, "weeks": weeks, "series": packed,
            "note": "Weekly drawdown from the running high, in percent, last close of each week since 1996; weeks are the Monday of each week, i0 is a line's first week."}
    return doc, hist


def build_fx(series, today):
    usd = {}
    meta = {}
    for c, pair, name, region in U.CURRENCIES:
        s = series.get(pair)
        if s and len(s) > 30:
            usd[c] = A.usd_value(s, pair)
            meta[c] = (name, region, pair)
    newest = max(s[-1][0] for s in usd.values())
    ret = {c: A.period_returns(s) for c, s in usd.items()}
    ret["USD"] = {p: 0.0 for p in FX_PERIODS}
    live = [c for c in usd if (date.fromisoformat(newest) - date.fromisoformat(usd[c][-1][0])).days <= STALE_DAYS]
    # cross rates now: units of column currency per one unit of row currency
    now = {c: usd[c][-1][1] for c in usd}
    now["USD"] = 1.0
    mx = [c for c in U.MATRIX if c in now]
    rates = [[None if a == b else r(A.cross(now[a], now[b]), 6 if now[a] / now[b] < 10 else 2) for b in mx] for a in mx]
    moves = {}
    for p in FX_PERIODS:
        grid = []
        for a in mx:
            row = []
            for b in mx:
                ra, rb = ret.get(a, {}).get(p), ret.get(b, {}).get(p)
                row.append(None if a == b or ra is None or rb is None else round(((1 + ra / 100) / (1 + rb / 100) - 1) * 100, 2))
            grid.append(row)
        moves[p] = grid
    ranked = [c for c in U.RANKED if c == "USD" or c in live]
    rank = {}
    for p in FX_PERIODS:
        st = A.strength({c: ret.get(c, {}).get(p) for c in ranked}, ranked)
        rank[p] = sorted([[c, v] for c, v in st.items()], key=lambda x: -x[1])
    rows = [{"ccy": "USD", "name": "US dollar", "region": "Americas", "pair": None, "per_usd": 1.0, "usd": 1.0, "date": newest,
             "vs_usd": ret["USD"], "from_high": None, "vol": None, "spark": None}]
    for c, pair, name, region in U.CURRENCIES:
        if c not in usd:
            continue
        s = usd[c]
        rows.append({"ccy": c, "name": name, "region": region, "pair": pair, "usd": r(s[-1][1], 6), "per_usd": r(1 / s[-1][1], 4),
                     "date": s[-1][0], "stale": c not in live, "vs_usd": ret[c], "from_high": A.from_high(s), "vol": A.ann_vol(s),
                     "from": s[0][0], "spark": [r(v, 6) for _, v in s[-130:]]})
    # an equal-weight dollar: the dollar against the average of every ranked currency, month by month since 1995
    months = sorted({m for c in ranked if c != "USD" for m, _ in A.month_ends(usd[c])})
    me = {c: dict(A.month_ends(usd[c])) for c in ranked if c != "USD"}
    dollar, level = [], 100.0
    for i in range(1, len(months)):
        a, b = months[i - 1], months[i]
        ch = [me[c][a] / me[c][b] - 1 for c in me if a in me[c] and b in me[c]]   # dollar's move against c
        if len(ch) >= 10:
            level *= 1 + sum(ch) / len(ch)
            dollar.append([b, round(level, 2)])
    hist = {"engine": ENGINE, "generated": today, "as_of": newest,
            "series": {c: {"name": meta[c][0], "m": [[m, r(v, 6)] for m, v in A.month_ends(usd[c])],
                           "yc": [[m, v] for m, v in A.year_change(A.month_ends(usd[c]))]} for c in usd},
            "dollar_equal_weight": {"m": dollar, "yc": [[m, v] for m, v in A.year_change(dollar)],
                                    "note": "The dollar against the plain average of %d currencies, rebased to 100 at the start." % (len(ranked) - 1)}}
    stocks_as_of = (series.get("SPY") or [[newest]])[-1][0]
    doc = {"engine": ENGINE, "version": VERSION, "generated": today, "as_of": newest, "stocks_as_of": stocks_as_of, "source": SOURCE,
           "periods": FX_PERIODS, "matrix": {"ccys": mx, "rates": rates, "moves": moves,
                                             "note": "Rates: units of the column currency for one unit of the row currency. Moves: percent change of the row currency against the column currency."},
           "rank": rank, "currencies": rows, "dollar_now": dollar[-1] if dollar else None,
           "notes": ["Strength is a currency's average move against every other ranked currency, the dollar included (gold is shown but not ranked).",
                     "vs USD is the currency's move against the dollar; a plus means it bought more dollars."]}
    return doc, hist


def lambda_handler(event=None, context=None):
    t0 = time.time()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    client = s3()
    key = fmp_key()
    syms = []
    for sym, _, _, back in U.ASSETS:
        syms.append(sym)
        if back:
            syms.append(back)
    syms += [pair for _, pair, _, _ in U.CURRENCIES]
    syms = list(dict.fromkeys(syms))
    series, bases, notes = {}, {}, {}
    book, loaded = payout_book(client, {x for x in syms if not price_only(x)})
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, s, basis, note in ex.map(lambda x: refresh(client, key, x, today) if price_only(x) else refresh_fund(client, key, x, today, book, loaded), syms):
            series[sym], bases[sym], notes[sym] = s, basis, note
    doc, hist = build_assets(series, bases, today)
    fx, fxh = build_fx(series, today)
    risk, riskh = build_risk(series, bases, today)
    missing = [s for s in syms if not series.get(s)]
    doc["missing"] = missing
    fx["missing"] = [s for s in missing if any(s == p for _, p, _, _ in U.CURRENCIES)]
    put_json(client, DOC_HIST, hist, max_age=3600)
    put_json(client, FX_HIST, fxh, max_age=3600)
    put_json(client, RISK_HIST, riskh, gz=True, max_age=3600)
    put_json(client, DOC, doc)
    put_json(client, FX, fx)
    put_json(client, RISK, risk)
    state = {"engine": ENGINE, "version": VERSION, "at": today, "seconds": round(time.time() - t0, 1),
             "symbols": len(syms), "served": len(syms) - len(missing), "missing": missing,
             "bases": {k: v for k, v in bases.items() if v}, "notes": notes, "as_of": doc["as_of"], "fx_as_of": fx["as_of"]}
    put_json(client, STATE, state)
    return {"ok": True, "as_of": doc["as_of"], "assets": len(doc["assets"]), "currencies": len(fx["currencies"]), "risk_assets": len(risk["assets"]),
            "spx_declines": len((risk.get("spx") or {}).get("declines") or []),
            "missing": missing, "seconds": state["seconds"]}
