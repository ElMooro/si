"""justhodl-regime-board -- what to hold in today's rates, inflation, liquidity, risk, carry and growth regime.

Khalid, 2026-12-17 05:34 UTC: "in current interest rates what would be best assets, best stocks best etfs to hold and
how much should you expect from them. In this inflation regime also, basically my system would scan and analysis the
entire regime from inflation to liquidity to risk to carry trade and give me best opportunities they it ranks by risk
and how much to expect from that position and how long it expect you to hold it for. It shoudl run against history
before presenting it".

Every day after the close this engine:
  * reads the regime from seventeen readings in six pillars (rates, inflation, liquidity, risk, carry, growth), each
    measured against its own past since 1985 (FRED, plus the S&P 500 and the dollar index from FMP);
  * finds the 24 past months that looked most like now (only months whose outcome was already known);
  * ranks asset classes, US sectors, US industries (Kenneth French's 12, dividends in), the largest ETFs and S&P 500
    stocks by what they did next over 1, 3, 6 and 12 months: return over Treasury bills, chance of beating bills,
    bad case, deepest fall during the hold, and the hold with the best return for its risk;
  * runs that same rule month by month since 2001 using only what was known each month, and publishes how it did.

Prices are real and dividends reinvested: the risk engine's private bank of FMP dividend-adjusted closes, and this
engine's own private bank for long-lived index mutual funds (the years before an ETF listed), metals, oil, the dollar
index and coins. No stand-in prices.

Writes data/regime-board.json (today's board), data/regime-board/history.json (readings and pillars since 1985, the
monthly top picks since 2001, top-pick portfolios), data/regime-board/picks.json (the feed for the asset picker,
portfolio builder and sell rules) and data/regime-board/_state.json. Descriptive: logs no signal, starts nothing.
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
import csv
import gzip
import io
import json
import math
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import rb_core as C
import rb_universe as U
import rb_signals as S
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-regime-board"
VERSION = "1.2.0"
METHOD = "1.2"          # ranking rule shown in the tables ("1.0" look-alike averages, "1.1" signal blend from the group's
                        # average, "1.2" the same blend from each asset's own usual result)
BLEND_FROM = "1996-01"  # months whose look-alike reads feed the blend's record of each signal's skill
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/regime-board.json"
HIST = "data/regime-board/history.json"
PICKS = "data/regime-board/picks.json"
STATE = "data/regime-board/_state.json"
OWN_BANK = "regime-board-bank/v1/"
RISK_BANK = "risk-engine-bank/v1/"
RISK_DOC = "data/risk-engine.json"
PICKER_BANK = "asset-picker-bank/"      # the asset picker's private monthly closes, former S&P 500 members included
FUNDS_LIST = "data/etf-universe/funds.json"   # every US fund (the ETF universe engine)
ETF_TOP = 150                            # the largest funds ranked in the ETF table
ETF_MIN_AUM = 1e9
DUMP = OWN_BANK + "inputs.json.gz"        # every input of a run, for offline study of the method
UA = "JustHodl-RegimeBoard/1.0"
FRED_START = "1980-01-01"
FMP_WINDOWS = [("1980-01-01", "1993-12-31"), ("1994-01-01", "2007-12-31"), ("2008-01-01", "2021-12-31"), ("2022-01-01", None)]
FRENCH_URL = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/12_Industry_Portfolios_CSV.zip"
FRENCH_PAGE = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html"

# name in the core -> FRED series, how a month is summarised. Daily series where they exist, so the month in progress
# has a reading; the engine falls back to the monthly series for months the daily one does not reach.
FRED = {
    "ff": [("DFF", "last"), ("FEDFUNDS", "last")],
    "tb3": [("DTB3", "last"), ("TB3MS", "last")],
    "gs10": [("DGS10", "last"), ("GS10", "last")],
    "cpi": [("CPIAUCSL", "last")],
    "core": [("CPILFESL", "last")],
    "m2": [("M2SL", "last")],
    "nfci": [("NFCI", "last")],
    "baa10y": [("BAA10Y", "last"), ("BAA10YM", "last")],
    "vix": [("VIXCLS", "mean"), ("VXOCLS", "mean")],
    "jp3m": [("IR3TIB01JPM156N", "last")],
    "usdjpy": [("DEXJPUS", "last"), ("EXJPUS", "last")],
    "dollar_fred": [("DTWEXBGS", "last"), ("TWEXMMTH", "last")],
    "unrate": [("UNRATE", "last")],
    "indpro": [("INDPRO", "last")],
}
SOURCE = {"fred": "https://fred.stlouisfed.org/", "fmp": "https://site.financialmodelingprep.com/",
          "french": FRENCH_PAGE}

# Other JustHodl desks whose current read is shown beside the board (read only, never used in the ranking).
DESKS = [
    ("data/macro-regime.json", "Macro regime"), ("data/global-business-cycle.json", "Global business cycle"),
    ("data/plumbing-gauges.json", "Plumbing gauges"), ("data/regime-map.json", "Risk map"),
    ("data/canary-warroom.json", "Canary war room"), ("data/global-liquidity.json", "Global liquidity"),
    ("data/risk-regime.json", "Risk regime"), ("data/yen-carry.json", "Yen carry"), ("data/carry-trade.json", "Carry trade"),
    ("data/dollar-desk.json", "Dollar desk"), ("data/bond-warroom.json", "Bond war room"),
    ("data/equity-risk-premium.json", "Equity risk premium"), ("data/return-outlook.json", "S&P 500 return outlook"),
]
DESK_FIELDS = ("regime", "label", "verdict", "headline", "stance", "phase", "state", "summary", "read", "posture", "quadrant")


# ---------------------------------------------------------------- input and output

def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def http(url, timeout=60, tries=3, accept="application/json"):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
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
    try:
        return json.loads(raw)
    except ValueError:
        return None


def put_json(client, key, obj, gz=True, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def qkey(sym):
    return urllib.parse.quote(sym, safe="")


def fred_series(sid, key):
    pts = []
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": FRED_START})))
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
        except Exception:  # noqa: BLE001
            pts = []
    if not pts:
        try:
            raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START), accept="text/csv")
            for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
                try:
                    pts.append((r[0], float(r[1])))
                except (IndexError, ValueError):
                    pass
        except Exception:  # noqa: BLE001
            pass
    return pts


def fred_monthly(name, key):
    """One monthly series from the first source, gaps filled by the next ones (each month from one source only)."""
    out, used = {}, []
    for sid, how in FRED[name]:
        m = C.to_monthly(fred_series(sid, key), how)
        added = 0
        for k, v in m.items():
            if k not in out:
                out[k] = v
                added += 1
        if added:
            used.append(sid)
    return out, used


def fmp_month_end(key, sym):
    """{month: last dividend-adjusted close} (plain close where FMP has no adjusted series)."""
    rows = {}
    for a, b in FMP_WINDOWS:   # FMP answers at most 5,000 rows a call
        q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), a, ("&to=" + b) if b else "", urllib.parse.quote(key))
        got = []
        for ep, field in (("dividend-adjusted", "adjClose"), ("light", "price")):
            try:
                data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/%s?%s" % (ep, q)))
            except Exception:  # noqa: BLE001
                data = []
            for x in data if isinstance(data, list) else []:
                if isinstance(x, dict):
                    v = x.get(field, x.get("close"))
                    if isinstance(x.get("date"), str) and C.is_num(v) and v > 0:
                        got.append((x["date"][:10], float(v)))
            if got:
                break
        for d, v in got:
            rows[d] = v
    return C.to_monthly(sorted(rows.items()), "last")


def own_bank(client, key, sym, today):
    """Monthly closes for a symbol this engine keeps itself: read whole from FMP every run (a handful of calls), the
    bank kept as the fallback when FMP does not answer."""
    held = get_json(client, OWN_BANK + qkey(sym) + ".json.gz") or {}
    try:
        px = fmp_month_end(key, sym) if key else {}
    except Exception:  # noqa: BLE001
        px = {}
    if len(px) >= max(12, len(held.get("px") or {}) - 3):
        put_json(client, OWN_BANK + qkey(sym) + ".json.gz", {"sym": sym, "px": px, "at": today}, max_age=86400)
        return sym, px, "ok"
    return sym, held.get("px") or {}, "kept the bank" if held.get("px") else "not served"


def risk_bank(client, sym):
    doc = get_json(client, RISK_BANK + qkey(sym) + ".json.gz") or {}
    rows = doc.get("rows") or []
    return sym, C.to_monthly([(r[0], r[1]) for r in rows if r and len(r) >= 2], "last")


def french(client, today):
    """{industry: {month: index}} from Kenneth French's 12 industries (value weighted, dividends in)."""
    rets, err = {}, None
    try:
        z = zipfile.ZipFile(io.BytesIO(http(FRENCH_URL, timeout=90, accept="*/*")))
        text = z.read(z.namelist()[0]).decode("latin-1")
        lines = text.splitlines()
        cols = None
        for ln in lines:
            cells = [c.strip() for c in ln.split(",")]
            if cols is None:
                if len(cells) > 5 and cells[1] == "NoDur":
                    cols = cells
                continue
            if not cells[0].isdigit() or len(cells[0]) != 6:
                if rets:
                    break      # the first table (value weighted monthly) ends at the first non-month line
                continue
            m = cells[0][:4] + "-" + cells[0][4:]
            for c, v in zip(cols[1:], cells[1:]):
                try:
                    rets.setdefault(c, {})[m] = float(v)
                except ValueError:
                    pass
        if rets:
            put_json(client, OWN_BANK + "french12.json.gz", {"rets": rets, "at": today}, max_age=86400)
    except Exception as e:  # noqa: BLE001
        rets, err = {}, "%s: %s" % (type(e).__name__, str(e)[:160])
    if not rets:
        rets = (get_json(client, OWN_BANK + "french12.json.gz") or {}).get("rets") or {}
    return {k: U.french_index(v) for k, v in rets.items()}, err


def fmp_json(key, path):
    try:
        d = json.loads(http("https://financialmodelingprep.com/stable/%s?apikey=%s" % (path, urllib.parse.quote(key))))
        return d if isinstance(d, list) else []
    except Exception:  # noqa: BLE001
        return []


def norm_ticker(t):
    return (t or "").strip().upper().replace(".", "-")


def sp500_history(key):
    """(current members, function(month) -> members at that month's end, {ticker: date removed}, {ticker: (name,
    sector)}), walking FMP's change list back from today (the same way the asset picker does)."""
    cons = fmp_json(key, "sp500-constituent")
    changes = fmp_json(key, "historical-sp500-constituent")
    now = {norm_ticker(c.get("symbol")) for c in cons if isinstance(c, dict) and c.get("symbol")}
    meta = {norm_ticker(c.get("symbol")): (c.get("name") or norm_ticker(c.get("symbol")), c.get("sector"))
            for c in cons if isinstance(c, dict) and c.get("symbol")}
    rows, removed_on = [], {}
    for c in changes:
        if not isinstance(c, dict):
            continue
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            add, rem = norm_ticker(c.get("addedTicker")), norm_ticker(c.get("removedTicker"))
            rows.append((ds, add, rem))
            if rem:
                removed_on[rem] = max(removed_on.get(rem, ""), ds)
    rows.sort(reverse=True)
    cache = {}

    def at(month):
        if month in cache:
            return cache[month]
        day = month + "-31"
        out = set(now)
        for cd, add, rem in rows:
            if cd <= day:
                break
            if add:
                out.discard(add)
            if rem:
                out.add(rem)
        out.discard("")
        cache[month] = out
        return out
    return now, (at if now and rows else None), removed_on, meta


def picker_bank(client, t):
    """{month: close} of a company from the asset picker's bank, without months when the ticker was another company."""
    pm = get_json(client, PICKER_BANK + "pm/" + qkey(t) + ".json.gz") or {}
    px = {}
    for r in pm.get("m") or []:
        if r and len(r) >= 2 and isinstance(r[0], str) and C.is_num(r[1]) and r[1] > 0:
            px[r[0][:7]] = float(r[1])
    ident = get_json(client, PICKER_BANK + "id/" + qkey(t) + ".json.gz") or {}
    return t, px, ident.get("same")


def fund_list(client, today):
    """[(ticker, name)] of the largest plain funds in the ETF universe: listed now, not leveraged, at least three years
    of prices, largest first."""
    fj = get_json(client, FUNDS_LIST) or {}
    cols = fj.get("columns") or []
    rows = [dict(zip(cols, r)) for r in fj.get("rows") or []]
    cut = "%04d%s" % (int(today[:4]) - 3, today[4:])
    ok = [f for f in rows if f.get("t") and f.get("current") and f.get("lev") not in (True, "True")
          and (f.get("aum") or 0) >= ETF_MIN_AUM and (f.get("inception") or "9999") <= cut]
    ok.sort(key=lambda f: -(f.get("aum") or 0))
    return [(norm_ticker(f["t"]), f.get("name") or f["t"]) for f in ok[:ETF_TOP]]


def desk_reads(client):
    """Short current reads of other JustHodl desks (shown beside the board; not used in the ranking)."""
    def one(item):
        key, name = item
        d = get_json(client, key)
        if not isinstance(d, dict):
            return None
        found = {}

        def look(obj, depth):
            if depth > 2 or not isinstance(obj, dict):
                return
            for f in DESK_FIELDS:
                v = obj.get(f)
                if isinstance(v, str) and 2 <= len(v) <= 160 and f not in found:
                    found[f] = v
                elif isinstance(v, dict):
                    for g in ("label", "name", "regime", "state"):
                        if isinstance(v.get(g), str) and f not in found:
                            found[f] = v[g]
            for k in ("current", "now", "latest", "today", "summary", "verdict", "headline"):
                if isinstance(obj.get(k), dict):
                    look(obj[k], depth + 1)
        look(d, 0)
        if not found:
            return None
        when = d.get("generated_at") or d.get("as_of") or d.get("updated_at") or d.get("generated")
        return {"desk": name, "doc": key, "as_of": when if isinstance(when, str) else None,
                "read": [[k, v] for k, v in found.items()][:3]}
    with ThreadPoolExecutor(max_workers=8) as pool:
        return [x for x in pool.map(one, DESKS) if x]


# ---------------------------------------------------------------- building the board

def r4(v, n=4):
    return round(v, n) if C.is_num(v) else None


GROUP_WORDS = {"assets": "asset classes", "sectors": "sectors", "industries": "industries", "etfs": "ETFs", "stocks": "S&P 500 stocks"}


def names_of_groups():
    return GROUP_WORDS


def edge_of(test, words):
    """How far each group's ranking can be trusted, from its own walk-forward test since 2001.

    tested: rank power (Spearman IC) t of 2 or more at a 1, 3 or 6 month hold, and the monthly top picks grew faster than
    the group's equal weight. weak: t of 1 or more and beat the group. none: anything else."""
    out = {}
    for g, tst in (test or {}).items():
        best_h, best_t = None, None
        for h in ("1", "3", "6"):
            x = (tst.get("ic") or {}).get(h)
            if x and C.is_num(x.get("t")) and (best_t is None or x["t"] > best_t):
                best_h, best_t = int(h), x["t"]
        port = tst.get("portfolio") or {}
        top_c = (port.get("top") or {}).get("cagr")
        grp_c = (port.get("group") or {}).get("cagr")
        beat = C.is_num(top_c) and C.is_num(grp_c) and top_c > grp_c
        if best_t is not None and best_t >= 2.0 and beat:
            level = "tested"
        elif best_t is not None and best_t >= 1.0 and beat:
            level = "weak"
        else:
            level = "none"
        name = words.get(g, g)
        if level == "tested":
            text = ("The ranking of %s held up in the monthly test since 2001: rank power t %.1f at a %d-month hold, and the top picks "
                    "grew %.1f%% a year against %.1f%% for the whole group." % (name, best_t, best_h, 100 * top_c, 100 * grp_c))
        elif level == "weak":
            text = ("The ranking of %s helped a little in the monthly test since 2001 (rank power t %.1f at a %d-month hold; top picks "
                    "%.1f%% a year against %.1f%% for the group), not enough to lean on alone." % (name, best_t, best_h, 100 * top_c, 100 * grp_c))
        else:
            text = ("No tested edge for %s: since 2001 this ranking did not reliably put the better ones on top%s. "
                    "Read the table as what history in similar months looked like, not as a pick list."
                    % (name, (" (top picks %.1f%% a year against %.1f%% for simply holding the whole group)" % (100 * top_c, 100 * grp_c))
                           if C.is_num(top_c) and C.is_num(grp_c) else ""))
        out[g] = {"level": level, "t": r4(best_t, 2) if best_t is not None else None, "h": best_h,
                  "top_cagr": r4(top_c), "group_cagr": r4(grp_c), "words": text}
    return out


def read_row(sym, name, group, cls, row, last_px_month, note=None, blend=None, bill=None, log_sd=None):
    """One ranked row for the page and the feed. row: the look-alike read (1.0); blend: the signal blend's read
    (1.1, 1.2), which then sets the score, the hold and the expected return; the look-alikes still give the worst fall.
    bill: {h: Treasury bill return over h months at today's rate}; log_sd: function(h) -> the asset's own usual spread of
    h-month results in logs, for the bad and good case and the chance of beating bills."""
    lead = blend if blend is not None else row
    best = lead.get("best") if lead else None
    reads = (row or {}).get("reads") or {}
    breads = (blend or {}).get("reads") or {}
    out = {"s": sym, "n": name, "g": group, "c": cls, "score": r4((lead or {}).get("score"), 3),
           "hold": best["h"] if best else None, "avoid": best is None, "last": last_px_month,
           "rr": r4(best.get("ratio"), 3) if best and best.get("ratio") is not None else None}
    if note:
        out["note"] = note
    hz = {}
    for h in C.HORIZONS:
        r, b = reads.get(h), breads.get(h)
        if not r and not b:
            continue
        e = {}
        if r:
            e = {"n": r["n"], "x": r4(r["exp_excess"]), "raw": r4(r["raw_excess"]), "usual": r4(r["usual_excess"]),
                 "tot": r4(r["exp_total"]), "med": r4(r["median_total"]), "p10": r4(r["p10"]), "p90": r4(r["p90"]),
                 "hit": r4(r["hit"], 3), "dd": r4(r["avg_dd"]), "wdd": r4(r["worst_dd"]), "sc": r4(r["score"], 3)}
        if blend is not None:
            if not b:
                e = {k: v for k, v in e.items() if k in ("n", "wdd", "dd", "raw", "usual")}
                e["x"] = e["tot"] = e["p10"] = e["hit"] = e["sc"] = None
            else:
                cash = (bill or {}).get(h) or 0.0
                bad, good, beat = C.outcome_range(b["exp_excess"] + cash, cash, log_sd(h) if log_sd else None)
                e.update({"x": r4(b["exp_excess"]), "z": r4(b["z"], 3), "sd": r4(b["sd"]), "sc": r4(b["score"], 3),
                          "rr": r4(b.get("ratio"), 3),
                          "tot": r4(b["exp_excess"] + cash), "p10": r4(bad), "p90": r4(good), "hit": r4(beat, 3),
                          "la": r4(r["exp_excess"]) if r else None})
        hz[str(h)] = e
    out["h"] = hz
    return out


def run(event=None, context=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("no FMP key")
    today = date.today().isoformat()
    this_month = today[:7]
    notes = {}

    # ---- readings
    raw, fred_used = {}, {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for name, (series, used) in zip(FRED, pool.map(lambda n: fred_monthly(n, fkey), list(FRED))):
            raw[name], fred_used[name] = series, used

    # ---- prices
    risk = get_json(client, RISK_DOC) or {}
    uni = risk.get("universe") or []
    current, member_at, removed_on, sp_meta = sp500_history(key)
    stocks = [(u["s"], u.get("n") or u["s"], u.get("sec")) for u in uni if u.get("k") == "stock" and u.get("sp")]
    if not stocks:
        # the risk engine has not run: today's members from FMP's list, prices from the asset picker's bank
        stocks = [(t, sp_meta.get(t, (t, None))[0], sp_meta.get(t, (t, None))[1]) for t in sorted(current)]
        notes["stocks"] = "today's S&P 500 members read from the asset picker's bank (the risk engine's bank is empty)"
    funds = [(u["s"], u.get("n") or u["s"]) for u in uni if u.get("k") == "fund"]
    if not funds:
        funds = fund_list(client, today)
    risk_syms = {u["s"] for u in uni}
    if event.get("only_stocks") is not None:
        stocks = stocks[: int(event["only_stocks"])]
    chain_syms = sorted({s for _, _, _, ch in U.ASSET_CLASSES for s, _ in ch} | {s for s, _ in U.SECTORS} | {"^GSPC", "DX-Y.NYB"})
    own = [s for s in chain_syms if s not in risk_syms or s in U.PRICE_SERIES or s in U.FUNDS_BEFORE_ETFS]
    from_risk = sorted({s for s in chain_syms if s not in own} | {s for s, _, _ in stocks if s in risk_syms}
                       | {s for s, _ in funds if s in risk_syms})
    from_picker = sorted(({s for s, _, _ in stocks} | {s for s, _ in funds}) - set(from_risk) - set(own))
    monthly = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, px, note in pool.map(lambda s: own_bank(client, key, s, today), own):
            monthly[sym] = px
            if note != "ok":
                notes[sym] = note
    with ThreadPoolExecutor(max_workers=24) as pool:
        for sym, px in pool.map(lambda s: risk_bank(client, s), from_risk):
            if px:
                monthly[sym] = px
            else:
                notes[sym] = "no prices in the risk engine's bank"
    unpriced = []
    with ThreadPoolExecutor(max_workers=24) as pool:
        for sym, px, _same in pool.map(lambda x: picker_bank(client, x), from_picker):
            if len(px) >= 12:
                monthly[sym] = px
            else:
                unpriced.append(sym)
    if unpriced:
        notes["unpriced"] = "no prices in the asset picker's bank: " + ", ".join(unpriced[:60])
    # S&P 500 members month by month: companies that later left are read from the asset picker's bank
    former = set()
    if member_at:
        for m in C.month_range(C.TEST_FROM, this_month):
            former |= member_at(m)
        former -= current
    gone_px, gone_missing = {}, 0
    with ThreadPoolExecutor(max_workers=24) as pool:
        for t, px, same in pool.map(lambda x: picker_bank(client, x), sorted(former)):
            if same is False and removed_on.get(t):
                cut = removed_on[t][:7]
                px = {m: v for m, v in px.items() if m <= cut}    # the later company on this ticker is a different one
            if len(px) >= 12:
                gone_px[t] = px
            else:
                gone_missing += 1
    ind, ferr = french(client, today)
    if ferr:
        notes["french"] = "Kenneth French's industry file not read (%s)%s" % (ferr, "; last copy used" if ind else "")

    raw["spx"] = monthly.get("^GSPC") or {}
    raw["dollar"] = monthly.get("DX-Y.NYB") or raw.get("dollar_fred") or {}
    feats = C.build_features(raw)

    grid = C.month_range(C.FEATURE_FROM, this_month)
    assets, splice_notes, names = {}, {}, {}
    ac_rows = []
    for sym, name, cls, chain in U.ASSET_CLASSES:
        ch = [(s, frm, monthly.get(s) or {}) for s, frm in chain]
        ch = [c for c in ch if c[2]]
        if not ch:
            notes[sym] = "no prices"
            continue
        assets[sym] = U.splice(ch)
        splice_notes[sym] = U.splice_note(ch)
        names[sym] = name
        ac_rows.append((sym, name, cls))
    for sym, name in U.SECTORS:
        if monthly.get(sym):
            assets[sym] = monthly[sym]
            names[sym] = name
    for code, name, etf in U.FRENCH:
        if ind.get(code):
            assets["FF:" + code] = ind[code]
            names["FF:" + code] = name
    for sym, name in funds:
        if sym not in assets and monthly.get(sym):
            assets[sym] = monthly[sym]
        names.setdefault(sym, name)
    stock_sec = {}
    for sym, name, sec in stocks:
        if monthly.get(sym) and len(monthly[sym]) >= U.STOCK_MIN_MONTHS:
            assets[sym] = monthly[sym]
            names[sym] = name
            stock_sec[sym] = sec
    last_full = C.add_months(this_month, -1)
    for t, px in gone_px.items():
        if t in assets:
            continue
        # a company whose prices stop (taken over, failed) counts at its last close afterwards, as cash would
        lastm = max(px)
        filled = dict(px)
        if lastm < last_full:
            for m in C.month_range(C.add_months(lastm, 1), last_full):
                filled[m] = px[lastm]
        assets[t] = filled
        names.setdefault(t, t)
        stock_sec[t] = "Former member"
    priced = {}
    if member_at:
        for y in range(int(C.TEST_FROM[:4]), int(this_month[:4]) + 1):
            mem = member_at("%d-06" % y)
            if mem:
                priced[str(y)] = round(sum(1 for t in mem if t in assets) / len(mem), 3)
    if "SPY" not in assets:
        raise RuntimeError("no S&P 500 prices")

    cash = dict(raw.get("tb3") or {})
    paths = C.Paths(grid, assets, cash)
    usual = C.Usual(paths)
    zb = C.ZBank(feats, grid)

    groups = {
        "assets": [s for s, _, _ in ac_rows],
        "sectors": [s for s, _ in U.SECTORS if s in assets],
        "industries": ["FF:" + c for c, _, _ in U.FRENCH if "FF:" + c in assets],
        "etfs": [s for s, _ in funds if s in assets],
        "stocks": sorted(stock_sec),
    }
    groups = {g: v for g, v in groups.items() if v}
    if event.get("dump"):
        # every input of the run, in one private file, so the method can be studied offline on the real data
        mem = {}
        if member_at:
            for m in C.month_range(C.TEST_FROM, this_month):
                mem[m] = sorted(member_at(m))
        def g6(series):
            return {m: float("%.6g" % v) for m, v in series.items() if C.is_num(v)}
        put_json(client, DUMP, {"at": today, "this_month": this_month, "raw": {k: g6(v) for k, v in raw.items()},
                                "assets": {k: g6(v) for k, v in assets.items()}, "names": names,
                                "groups": groups, "stock_sec": stock_sec, "cash": g6(cash), "members": mem,
                                "current": sorted(current), "notes": notes, "splices": splice_notes,
                                "classes": {s: c for s, _, c in ac_rows}}, max_age=60)
        return {"ok": True, "dump": DUMP, "coverage": {g: len(v) for g, v in groups.items()}, "notes": notes,
                "priced_share_by_year": priced, "elapsed": round(time.time() - t0, 1)}

    # ---- today: the latest month whose readings cover every pillar
    t = None
    for m in reversed(grid):
        zt = zb.z(m, zb.stats(m))
        if zt and len(C.pillar_reads(zt)) == len(C.PILLARS):
            t = m
            break
    if t is None:
        raise RuntimeError("no month with readings in every pillar")
    allsyms = sorted({s for g in groups.values() for s in g} | {"SPY"})
    rd = C.read_month(zb, paths, usual, t, allsyms)
    last_px = {s: max(m for m in assets[s]) for s in allsyms if assets.get(s)}

    # ---- every month's look-alike read since 1996 (the test and the blend's record of skill use them)
    method = event.get("method") or METHOD
    test_to = C.add_months(this_month, -1)
    reads = {t: rd}
    for m in grid:
        if BLEND_FROM <= m <= test_to and m != t:
            reads[m] = C.slim(C.read_month(zb, paths, usual, m, allsyms))
    mem_fns = {"stocks": member_at} if member_at else {}
    blends, per = S.build(paths, usual, groups, reads, members=mem_fns, start=BLEND_FROM, last=t, rule=method)
    tb = (raw.get("tb3") or {}).get(t) or (cash.get(C.add_months(t, -1)) if cash else None) or 0.0
    bill = {h: (1 + tb / 100.0 / 12.0) ** h - 1 for h in C.HORIZONS}
    spy_blend = (per.get(t, {}).get("assets") or ({}, {}))[0].get("SPY")

    tables_as_of = {}

    def blend_rows(g):
        """The blend's rows for group g at t, or at the latest month where most of the group had prices (Kenneth
        French's industry files run a month or two behind, so at t they would all read as avoid)."""
        need = max(1, len(groups[g]) // 2)
        for m in sorted(per, reverse=True):
            got = (per[m].get(g) or ({}, {}))[0]
            if len([s for s in groups[g] if (got.get(s) or {}).get("reads")]) >= need:
                tables_as_of[g] = m
                return got
        tables_as_of[g] = t
        return {}

    def spread_at(s, m):
        """The asset's own usual spread in logs, from outcomes known at month m."""
        return (lambda h: usual.log_sd(s, h, paths.pos[m] - h)) if s in paths.L else None

    def table(g, cls_of):
        rows = []
        brows = blend_rows(g) if method != "1.0" else None
        for s in groups[g]:
            if g == "stocks" and current and s not in current:
                continue
            row = rd["rows"].get(s)
            rows.append(read_row(s, names.get(s, s), g, cls_of(s), row, last_px.get(s), splice_notes.get(s),
                                 blend=(brows.get(s) or {}) if brows is not None else None, bill=bill, log_sd=spread_at(s, tables_as_of.get(g, t))))
        # same expected return: less risk first (ties are common where the blend has no skill, e.g. sectors)
        rows.sort(key=lambda r: (r["avoid"], -(r["score"] if r["score"] is not None else -99), -(r.get("rr") if r.get("rr") is not None else -99)))
        spy = read_row("SPY", "S&P 500", g, "Benchmark", rd["rows"].get("SPY"), last_px.get("SPY"), splice_notes.get("SPY"),
                       blend=(spy_blend or {}) if method != "1.0" else None, bill=bill, log_sd=spread_at("SPY", t))
        spy["bench"] = True
        rows = [spy] + [r for r in rows if r["s"] != "SPY"]
        return rows

    cls_ac = {s: c for s, _, c in ac_rows}
    tables = {
        "assets": table("assets", lambda s: cls_ac.get(s)) if "assets" in groups else [],
        "sectors": table("sectors", lambda s: "US sector") if "sectors" in groups else [],
        "industries": table("industries", lambda s: "US industry") if "industries" in groups else [],
        "etfs": table("etfs", lambda s: "ETF") if "etfs" in groups else [],
        "stocks": table("stocks", lambda s: stock_sec.get(s) or "Stock") if "stocks" in groups else [],
    }

    # ---- the past months that looked like now, and what the S&P 500 did next
    an = []
    for m, d in rd["analogs"].get(3) or []:
        i = paths.pos[m]
        x3 = paths.fwd("SPY", 3)[i]
        x12 = paths.fwd("SPY", 12)[i] if i + 12 < paths.n else None
        an.append({"m": m, "d": r4(d, 3), "pillars": {k: r4(v, 2) for k, v in C.pillar_reads(zb.z(m, zb.stats(t))).items()},
                   "spy3": r4(x3[1]) if x3 else None, "spy12": r4(x12[1]) if x12 else None})

    # ---- the readings now, a year ago and against their past
    st = zb.stats(t)
    readings = []
    for k, pil, label, unit, high in C.FEATURES:
        s = feats.get(k) or {}
        v = s.get(t)
        y = s.get(C.add_months(t, -12))
        z = rd["z"].get(k)
        readings.append({"k": k, "p": pil, "label": label, "unit": unit, "high_means": high, "v": r4(v, 3),
                         "yago": r4(y, 3), "z": r4(z, 2), "pct": r4(0.5 * (1 + math.erf(z / math.sqrt(2))), 3) if C.is_num(z) else None,
                         "mean": r4(st[k][0], 3) if k in st else None})

    # ---- the test since 2001 (only what was known each month)
    bt, timeline, compare = {}, [], {}
    if not event.get("skip_test"):
        mem_arg = {"stocks": member_at} if member_at else None
        b10, tl10 = C.walk_forward(zb, paths, usual, groups, test_from=C.TEST_FROM, test_to=test_to, top_n=C.TOP_N,
                                   bench="SPY", members=mem_arg, reads=reads)
        b11, tl11 = C.walk_forward(zb, paths, usual, groups, test_from=C.TEST_FROM, test_to=test_to, top_n=C.TOP_N,
                                   bench="SPY", members=mem_arg, reads=reads,
                                   rows_fn=lambda m, g: S.rows_from((per.get(m, {}).get(g) or ({}, {}))[1], "1.1"))
        b12, tl12 = C.walk_forward(zb, paths, usual, groups, test_from=C.TEST_FROM, test_to=test_to, top_n=C.TOP_N,
                                   bench="SPY", members=mem_arg, reads=reads,
                                   rows_fn=lambda m, g: S.rows_from((per.get(m, {}).get(g) or ({}, {}))[1], "1.2"))
        bt, timeline = {"1.0": (b10, tl10), "1.1": (b11, tl11)}.get(method, (b12, tl12))
        for name, bb in (("1.0", b10), ("1.1", b11), ("1.2", b12)):
            for g, r in bb.items():
                port = {k: v for k, v in (r["portfolio"] or {}).items() if k != "series"}
                compare.setdefault(g, {})[name] = {
                    "ic": {str(h): ({k: r4(v, 3) for k, v in x.items()} if x else None) for h, x in r["ic"].items()},
                    "record": r["record"] and {k: r4(v) for k, v in r["record"].items() if k != "eras"},
                    "portfolio": {k: ({kk: r4(vv) for kk, vv in v.items()} if isinstance(v, dict) else v) for k, v in port.items()} or None}
    blend_now = {}
    for g, (rows_, rdb) in (per.get(t) or {}).items():
        blend_now[g] = {str(h): {"weights": {k: r4(w, 3) for k, w in x["weights"].items()}, "skill": r4(x["skill"], 3),
                                 "base": r4(x["base"]), "usual": r4(x["usual"]), "spread": r4(x["spread"])} for h, x in rdb.items()}
    test = {}
    curves = {}
    for g, r in bt.items():
        port = dict(r["portfolio"] or {})
        curves[g] = port.pop("series", None)
        best_assets = sorted(r["asset"].items(), key=lambda kv: -kv[1]["picked"])[:40]
        test[g] = {"ic": {str(h): ({k: r4(v, 3) for k, v in x.items()} if x else None) for h, x in r["ic"].items()},
                   "record": r["record"] and {k: (r4(v) if not isinstance(v, list) else [{kk: (r4(vv) if C.is_num(vv) else vv) for kk, vv in e.items()} for e in v])
                                              for k, v in r["record"].items()},
                   "portfolio": {k: ({kk: r4(vv) for kk, vv in v.items()} if isinstance(v, dict) else v) for k, v in port.items()} or None,
                   "strict": r.get("strict"),
                   "most_picked": [{"s": s, "n": names.get(s, s), "picked": a["picked"], "beat_bills": r4(a["beat_bills"], 3),
                                    "avg_excess": r4(a["avg_excess"]), "beat_group": r4(a["beat_group"], 3)} for s, a in best_assets]}
        for row in tables.get(g, []):
            a = r["asset"].get(row["s"])
            if a:
                row["rec"] = {"picked": a["picked"], "beat_bills": r4(a["beat_bills"], 3), "avg_excess": r4(a["avg_excess"]),
                              "beat_group": r4(a["beat_group"], 3)}
            elif not row.get("bench"):
                row["rec"] = {"picked": 0}

    edge = edge_of(test, names_of_groups())
    for g, rows in tables.items():
        for row in rows:
            row["edge"] = (edge.get(g) or {}).get("level")

    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    words = C.describe(feats, t)
    pillars = [{"p": p, "name": n, "z": r4(rd["pillars"].get(p), 2), "words": words.get(p)} for p, n in C.PILLARS]
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": t, "prices_to": last_px.get("SPY"),
        "pillars": pillars, "readings": readings, "analogs": an, "tables": tables, "test": test,
        "method_used": method, "tested_method": method if bt else None, "tables_as_of": tables_as_of, "edge": edge, "compare": compare, "blend": blend_now, "signals": [[k, n] for k, n in S.SIGNALS],
        "desks": desk_reads(client),
        "settings": {"horizons": list(C.HORIZONS), "analogs": C.K, "gap_months": C.GAP, "shrink": C.SHRINK,
                     "min_analogs": C.MIN_ANALOGS, "test_from": C.TEST_FROM, "top_n": C.TOP_N, "readings_from": C.FEATURE_FROM},
        "coverage": {g: len(v) for g, v in groups.items()},
        "sp500_history": {"point_in_time": bool(member_at), "former_members_priced": len(gone_px),
                          "former_members_without_prices": gone_missing, "share_of_members_priced_by_year": priced},
        "sources": {"fred_used": fred_used, "splices": splice_notes, **SOURCE},
        "notes": notes,
        "method": [
            "Seventeen readings in six pillars describe each month since 1985. Each reading is compared only with its own "
            "past (a z-score up to that month). Monthly releases (CPI, M2, unemployment, industrial production, Japan's "
            "rate) are used one month late, when they were actually out.",
            "The readings are today's versions of the data. Some series (CPI, M2, industrial production, unemployment) were "
            "later revised, so the test saw slightly cleaner numbers than investors had at the time.",
            "The %d past months closest to now, at least %d months apart, are the look-alikes; for a hold of h months only "
            "months whose h-month outcome was already known count." % (C.K, C.GAP),
            "Method 1.2 (used in the tables): six price signals per asset (12-month and 3-month momentum, price against its "
            "10-month average, low volatility, long-term reversal, and what the asset did after the look-alike months). For "
            "every past month whose result was known, the engine measured how well each signal ranked each group over the "
            "next 1, 3, 6 and 12 months. A signal's weight today = its skill in the look-alike months, pulled toward its "
            "skill in all months; signals that did not help get no weight.",
            "Expected return over bills = the asset's own usual result, shifted by two things: what the look-alike months did "
            "to the whole group against its usual average, and the blend's past skill x the asset's blended score. The shift "
            "is scaled by the asset's own usual spread, so months that lift stocks by ten points can move short Treasuries "
            "by a fraction of a point. An asset whose own record is short or wild (coins, young companies) leans on the "
            "group's middle usual result.",
            "The bad and good case (1 in 10 each) and the chance of beating bills spread the results evenly in logs around the "
            "expected return, with the asset's own usual spread, so a loss never reads as more than all of the money. For very "
            "wild assets the average is lifted by a few huge years, so the chance of beating bills can be under half while "
            "the expected return is above bills. The worst fall is the deepest drop seen after the look-alike months.",
            "Score = expected return over bills per year. Risk (spread, bad case, worst fall) is shown beside it, not inside it: "
            "dividing by risk floated cash-like funds to the top and lost to simply holding the group in the monthly test. "
            "The hold is the horizon with the best yearly expected return that beats bills; none = avoid.",
            "Method 1.1 (used until December 23, 2026) started every asset from the group's average instead of its own usual "
            "result, which made the expected return of quiet assets far too high. Its record is kept beside the others and does "
            "not describe today's tables: the record shown for the tables is method 1.2's own, run the same way.",
            "Method 1.0 (the first version, still tested beside it): each asset's own average after the %d look-alike "
            "months, pulled toward its usual result. Its test showed no reliable ranking power, so it no longer sets the "
            "tables; all records are shown." % C.K,
            "The same rule ran every month since %s using only what was known then; its record is shown as it came out, "
            "good or bad." % C.TEST_FROM,
            "Asset classes are real funds: long-lived index mutual funds before the ETF listed (see each row's sources).",
            "Stocks are tested on the companies in the S&P 500 at each month end, former members included; a company "
            "whose prices stop counts at its last close. Where former members' prices are missing the test leans "
            "toward survivors (survivorship bias) and reads better than it was; each year's share of members with "
            "prices is shown.",
        ],
    }
    doc["elapsed_seconds"] = round(time.time() - t0, 1)

    hist = {"engine": ENGINE, "as_of": t, "generated_at": generated,
            "readings": {k: {m: r4(v, 3) for m, v in sorted((feats.get(k) or {}).items())} for k in C.FEATURE_KEYS},
            "labels": {k: {"p": p, "label": l, "unit": u} for k, p, l, u, _ in C.FEATURES},
            "pillars": {m: {k: r4(v, 2) for k, v in C.pillar_reads(zb.z(m, zb.stats(m))).items()} for m in grid if m >= "1990-01"},
            "top": [{"m": x["m"], "top": x["top"]} for x in timeline], "curves": curves, "names": names}

    feed = {"engine": ENGINE, "as_of": t, "generated_at": generated, "regime": {p["p"]: {"z": p["z"], "words": p["words"]} for p in pillars},
            "contract": "one row per asset: s symbol (FF:<code> is a Kenneth French industry), g group, hold months (null = avoid), "
                        "x expected return over bills for that hold (fraction), tot expected total return, p10 bad case (1 in 10), hit chance of "
                        "beating bills, wdd worst fall during the hold after the look-alike months, score (methods 1.1 and 1.2: expected return over bills per year, fraction), "
                        "rec the rule's own record on this asset since 2001, edge whether the ranking in this group held up in the "
                        "monthly test since 2001 (tested: rank power t of 2 or more at a 1 to 6 month hold and its top picks beat the "
                        "group's equal weight; weak: t of 1 or more and beat the group; none: no reliable ranking power, use as context only)",
            "method": method, "tables_as_of": tables_as_of,
            "rows": []}
    for g, rows in tables.items():
        for r in rows:
            if r.get("bench") and g != "assets":
                continue
            h = r["h"].get(str(r["hold"])) if r["hold"] else None
            feed["rows"].append({"s": r["s"], "n": r["n"], "g": g, "hold": r["hold"], "score": r["score"],
                                 "x": h and h.get("x"), "tot": h and h.get("tot"), "p10": h and h.get("p10"), "hit": h and h.get("hit"),
                                 "wdd": h and h.get("wdd"), "rec": r.get("rec"), "edge": r.get("edge")})

    if event.get("dry"):
        return {"dry": True, "as_of": t, "coverage": doc["coverage"], "notes": notes, "elapsed": doc["elapsed_seconds"],
                "sp500_history": doc["sp500_history"], "analogs": an, "desks": doc["desks"],
                "pillars": pillars, "top": {g: [(r["s"], r["hold"], r["score"]) for r in rows[:8]] for g, rows in tables.items()},
                "test": {g: {"ic": x["ic"], "record": x["record"] and {k: v for k, v in x["record"].items() if k != "eras"},
                             "portfolio": x["portfolio"]} for g, x in test.items()}}
    put_json(client, HIST, hist, max_age=3600)
    put_json(client, PICKS, feed)
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": t, "coverage": doc["coverage"],
             "notes": len(notes), "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
