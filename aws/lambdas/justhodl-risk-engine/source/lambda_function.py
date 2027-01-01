"""justhodl-risk-engine -- the shelf behind the portfolio risk page (risk-engine.html).

Khalid, 2026-12-17 05:06 UTC, on a list that included "Portfolio risk engine: value at risk, expected loss in a crash,
and your holdings run through 2008, 2020 and 2022 crisis replays": "I like these build all of them".

The page does the portfolio math in the reader's browser, so holdings never leave it. This engine keeps what that math
needs, every day after the close:
  * dividend-adjusted daily returns since 1996 for every S&P 500 member, the largest plain ETFs, the market, sector,
    bond, metal and world funds and the main coins, on one calendar (the S&P 500 fund's trading days);
  * for the days before a symbol traded, a clearly marked stand-in fitted on its first three years (market, 10-year
    yield change and, for stocks, its sector fund's move over the market), dropped when it explains too little;
  * per symbol: market value or fund assets, sector, average dollars traded a day, volatility, market beta and weekly
    sensitivities to eight factors (S&P 500, Nasdaq 100, 10-year yield, high yield spread, dollar, oil, gold, VIX);
  * the crisis windows, shock scenarios, reference portfolios and the S&P 500's sector weights.

Sources: Financial Modeling Prep dividend-adjusted daily closes (banked privately per symbol under risk-engine-bank/),
FRED for the 10-year yield, high yield spread, dollar index, oil and VIX. Writes data/risk-engine.json,
data/risk-engine/calendar.json, data/risk-engine/s/<SYMBOL>.json and data/risk-engine/_state.json. Descriptive: no
signal is logged, nothing is started. A run that runs short of time keeps what it fetched and finishes on the next run.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import market_symbols as MS
import re_build as B
import re_universe as U
import steady_line as SL
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-risk-engine"
VERSION = "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/risk-engine.json"
CAL = "data/risk-engine/calendar.json"
SYM = "data/risk-engine/s/%s.json"
STATE = "data/risk-engine/_state.json"
BANK = "risk-engine-bank/v1/"
MARKET_MAP = "data/market-map.json"
ETF_FUNDS = "data/etf-universe/funds.json"
UA = "JustHodl-RiskEngine/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
FRED_START = "1990-01-01"
SOURCE = {"name": "Financial Modeling Prep (dividend-adjusted daily closes) and FRED",
          "url": "https://site.financialmodelingprep.com/",
          "fred": "https://fred.stlouisfed.org/"}


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2 * (k + 1))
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


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def bank_key(sym):
    return BANK + urllib.parse.quote(sym, safe="") + ".json.gz"


def fmp_rows(key, sym, since, to=None):
    """(date, adjusted close, volume) rows; falls back to the plain close for symbols without an adjusted series."""
    q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), since, ("&to=" + to) if to else "",
                                           urllib.parse.quote(key))
    out = []
    if not MS.plain_close(sym):   # pairs, coins, futures and indexes: FMP rounds some "adjusted" closes to the cent
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q))
            for x in data if isinstance(data, list) else []:
                if isinstance(x, dict):
                    out.append((x.get("date"), x.get("adjClose"), x.get("volume")))
        except Exception:  # noqa: BLE001
            out = []
    if not out:
        data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/light?" + q))
        for x in data if isinstance(data, list) else []:
            if isinstance(x, dict):
                out.append((x.get("date"), x.get("price", x.get("close")), x.get("volume")))
    rows = {}
    for d, c, v in out:
        try:
            c = float(c)
        except (TypeError, ValueError):
            continue
        if isinstance(d, str) and c > 0:
            rows[d[:10]] = (d[:10], c, float(v) if isinstance(v, (int, float)) else 0.0)
    return sorted(rows.values())


def refresh(client, key, sym, today, deadline):
    """(sym, rows, note): the private bank brought up to date. Past the deadline the bank is used as it is."""
    held = get_json(client, bank_key(sym))
    rows = [tuple(r) for r in (held or {}).get("rows") or []]
    if time.time() > deadline:
        return sym, rows, "time" if not rows else "kept"
    if held and held.get("missing") and date.today().weekday() != 0:
        return sym, [], "not served (asked again on Mondays)"

    def whole():
        out = []
        for a, b in WINDOWS:   # FMP answers at most 5,000 rows a call
            out += fmp_rows(key, sym, a, b)
        return sorted({r[0]: r for r in out}.values())
    note = "ok"
    try:
        if rows and MS.plain_close(sym) and held.get("src") != "plain":
            new, note = whole(), "history read again (plain closes)"
            rows = [] if new else rows
        elif rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            if B.rebased([(r[0], r[1]) for r in rows], [(r[0], r[1]) for r in new], SL.SAME):
                joined, by = SL.join(rows, new)      # a payout or split moved every earlier close by one factor: past days keep their moves
                if joined:
                    rows, new, note = joined, [], "history kept, moved by %.4f after a payout or split" % by
                else:
                    new, rows, note = whole(), [], "history read again (no days in common)"
        else:
            new = whole()
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept the bank (%s)" % type(e).__name__
    if not rows and not new:
        put_json(client, bank_key(sym), {"sym": sym, "rows": [], "missing": True, "at": today})
        return sym, [], "not served"
    merged = {r[0]: r for r in rows}
    merged.update({r[0]: r for r in new})
    rows = sorted(merged.values())
    put_json(client, bank_key(sym), {"sym": sym, "rows": [list(r) for r in rows], "at": today,
                                    "src": "plain" if MS.plain_close(sym) else "adjusted"})
    return sym, rows, note


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": FRED_START})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START))
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


def fmp_sym(t):
    return str(t or "").replace(".", "-").upper()


def sp500(client):
    """S&P 500 members with sector and market value, from the site's S&P 500 market map."""
    doc = get_json(client, MARKET_MAP) or {}
    out = {}
    for t in doc.get("tiles") or []:
        s, mc = fmp_sym(t.get("t")), t.get("mc")
        if not s or s in U.DUAL_DROP or not isinstance(mc, (int, float)) or mc <= 0:
            continue
        sec = U.SECTOR_NAME.get(t.get("s"), t.get("s"))
        if s not in out or mc > out[s]["mc"]:
            out[s] = {"mc": float(mc), "sec": sec}
    return out


def top_funds(client):
    doc = get_json(client, ETF_FUNDS) or {}
    cols, rows = doc.get("columns") or [], doc.get("rows") or []
    ix = {c: i for i, c in enumerate(cols)}
    out = {}
    for r in rows:
        try:
            t, aum, lev = fmp_sym(r[ix["t"]]), r[ix["aum"]], r[ix["lev"]]
        except (KeyError, IndexError, TypeError):
            continue
        if t and not lev and isinstance(aum, (int, float)) and aum > 0:
            out[t] = max(out.get(t, 0), float(aum))
    return dict(sorted(out.items(), key=lambda kv: -kv[1])[:U.N_ETFS]), {t: a for t, a in out.items()}


def names(key, syms):
    out = {}
    for i in range(0, len(syms), 50):
        part = syms[i:i + 50]
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (
                urllib.parse.quote(",".join(part)), urllib.parse.quote(key))))
        except Exception:  # noqa: BLE001
            continue
        for q in data if isinstance(data, list) else []:
            if isinstance(q, dict) and q.get("symbol"):
                out[q["symbol"]] = {"name": q.get("name"), "cap": q.get("marketCap")}
    return out


def run(event=None, context=None):
    event = event or {}
    t0 = time.time()
    left = (context.get_remaining_time_in_millis() / 1000.0) if context else 880.0
    deadline = t0 + max(60.0, left - 330.0)          # leave time to build and write
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("no FMP key")
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    today = date.today().isoformat()

    members = sp500(client)
    funds, all_funds = top_funds(client)
    fixed = {s: (n, k) for s, n, k in U.FIXED}
    syms = [s for s, _, _ in U.FIXED]
    syms += [s for s, _ in sorted(members.items(), key=lambda kv: -kv[1]["mc"]) if s not in fixed]
    syms += [s for s in funds if s not in fixed and s not in members]
    if event.get("only"):
        keep = set(event["only"]) | {"SPY", "QQQ", "GLD"} | set(U.SECTOR_ETF.values())
        syms = [s for s in syms if s in keep]
    bank, notes = {}, {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        for sym, rows, note in pool.map(lambda s: refresh(client, key, s, today, deadline), syms):
            bank[sym] = rows
            if note not in ("ok", "kept"):
                notes[sym] = note
    behind = [s for s, n in notes.items() if n == "time"]

    spy_rows = [(r[0], r[1]) for r in bank.get("SPY") or []]
    cal = B.calendar(spy_rows, today)
    if len(cal) < 5000:
        raise RuntimeError("S&P 500 fund history too short (%d days)" % len(cal))
    n = len(cal)
    rets, first = {}, {}
    for s in syms:
        i0, r = B.align([(x[0], x[1]) for x in bank.get(s) or []], cal)
        if i0 is not None:
            rets[s], first[s] = r, i0
    spy = rets["SPY"]
    fred_lv = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        for f, pts in zip([f for f in U.FACTORS if f["src"] == "fred"],
                          pool.map(lambda f: fred(f["sym"], fkey), [f for f in U.FACTORS if f["src"] == "fred"])):
            fred_lv[f["id"]] = B.levels_on(B.clean(pts), cal)
    d10 = B.diff_on(fred_lv.get("rates") or [None] * n, "chg")

    ends = B.week_ends(cal)[-(U.FACTOR_WEEKS + 1):]
    fweek = {}
    for f in U.FACTORS:
        if f["src"] == "bank":
            fweek[f["id"]] = B.weekly(rets.get(f["sym"]) or [None] * n, ends)
        else:
            fweek[f["id"]] = B.weekly_levels(fred_lv.get(f["id"]) or [None] * n, ends, f["kind"])

    q = names(key, [s for s in rets if s not in fixed])
    uni, out_files = [], {}
    for s in syms:
        if s not in rets:
            continue
        own = rets[s]
        kind = fixed[s][1] if s in fixed else ("stock" if s in members else "fund")
        sec = (members.get(s) or {}).get("sec")
        sec_etf = U.SECTOR_ETF.get(sec) if kind == "stock" else None
        sec_ret = rets.get(sec_etf) if sec_etf else None
        filled, proxy = (own, None) if kind == "coin" or s == "SPY" else B.stand_in(own, first[s], spy, sec_ret, d10)
        if proxy:
            proxy["sec_etf"] = sec_etf if proxy.get("sector_beta") is not None else None
        rows = bank[s]
        wk = B.weekly(own, ends)
        fb = {}
        for f in U.FACTORS:
            b = B.slope(wk, fweek[f["id"]])
            if b is not None:
                fb[f["id"]] = round(b, 5 if f["kind"] == "chg" else 4)
        last_i = max(k for k in range(n) if own[k] is not None)
        meta = {"s": s, "n": fixed[s][0] if s in fixed else ((q.get(s) or {}).get("name") or s), "k": kind,
                "sec": sec, "mc": (members.get(s) or {}).get("mc") or all_funds.get(s) or (q.get(s) or {}).get("cap"),
                "sp": s in members, "i0": first[s], "p0": proxy["from"] if proxy else None,
                "last": cal[last_i], "px": round(rows[-1][1], 4) if rows else None,
                "adv": round(B.adv(rows, in_dollars=(kind == "coin")) or 0) or None, "vol": None, "beta": None, "fb": fb}
        v, b = B.ann_vol(own), B.beta(own, spy)
        meta["vol"] = round(v, 4) if v is not None else None
        meta["beta"] = round(b, 3) if b is not None else None
        if last_i < n - 1 - 5:
            meta["stale"] = True
        uni.append(meta)
        out_files[s] = {"s": s, "i0": first[s], "p0": meta["p0"], "proxy": proxy, "scale": U.SCALE, "r": B.pack(filled)}

    sectors = {}
    tot = sum(m["mc"] for m in members.values())
    for m in members.values():
        sectors[m["sec"]] = sectors.get(m["sec"], 0) + m["mc"] / tot if tot else 0
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": cal[-1], "first": cal[0],
           "days": n, "scale": U.SCALE, "bench": U.BENCH, "universe": uni,
           "crises": B.crisis_index(cal, U.CRISES), "stress": U.STRESS, "factors": U.FACTORS, "scenarios": U.SCENARIOS,
           "factor_weeks": {"from": cal[ends[0]], "to": cal[ends[-1]], "weeks": len(ends) - 1},
           "reference": U.REFERENCE, "spx_sectors": {k: round(v, 4) for k, v in sorted(sectors.items(), key=lambda kv: -kv[1])},
           "coverage": {"symbols": len(syms), "read": len(uni), "behind": behind,
                        "left_out": sorted(s for s in syms if s not in rets), "notes": notes},
           "source": SOURCE,
           "method": [
               "Daily returns are dividend-adjusted closes (dividends reinvested), on the S&P 500 fund's trading days "
               "since %s. Coins trade every day; their weekend moves land on the next trading day." % cal[0],
               "Before a symbol traded, a stand-in fills its days only when its first three years of real moves are "
               "explained well enough (r2 at least %.2f) by the market, the 10-year yield and, for stocks, the sector fund's "
               "move over the market. Stand-in days are marked on the page and can be switched off." % U.PROXY_R2,
               "Factor sensitivities are slopes of a symbol's weekly moves on each factor's weekly moves over the last %d "
               "weeks, one factor at a time, so a scenario's effect is a straight-line estimate." % U.FACTOR_WEEKS,
               "Average dollars traded a day are the last %d sessions' close times volume." % U.ADV_DAYS]}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "as_of": cal[-1], "read": len(uni), "behind": len(behind), "left_out": doc["coverage"]["left_out"]}
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda kv: put_json(client, SYM % urllib.parse.quote(kv[0], safe=""), kv[1], max_age=3600),
                      out_files.items()))
    put_json(client, CAL, {"engine": ENGINE, "as_of": cal[-1], "dates": cal}, max_age=3600)
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": cal[-1], "read": len(uni),
             "behind": len(behind), "left_out": doc["coverage"]["left_out"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
