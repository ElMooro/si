"""justhodl-factor-model - a Barra-style factor risk model of the US stock market, rebuilt every morning.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (item 1 of the list he answered: a factor risk model
splitting every stock's moves into value, momentum, size, quality, low volatility and sector/industry, with daily
factor returns, exposures per stock and factor crowding).

Data already in the system, nothing paid and nothing new to sign up for:
  * the factor book (justhodl-bank-factors, daily 02:50 UTC): which symbols are US common stocks, their sector, market
    value, valuation and profitability ratios, short interest
  * split-adjusted daily bars of every US stock since 2021-08-26 (justhodl-polygon-full, ~03:11 UTC)
  * fundamentals as first filed with the SEC (justhodl-fundamentals-history), so a past month sees only what had
    been filed by then
  * the S&P 500 market map (members and market values) and the leaders list (data/stock-order.json)
  * Kenneth French's free data library (Dartmouth) for the long record of the same styles since 1963
  * the hedge fund long book that justhodl-crowding-board writes after this engine (the day before's, optional)

Writes:
  data/factor-model.json             the page: factor returns, crowding, S&P 500 tilt and risk, long record since 1996
  data/factor-model/exposures.json   reusable: every stock's exposures, specific risk and the factor covariance, for
                                     any engine that needs portfolio risk 
  data/factor-model/stocks.json      every stock's exposures, risk split and return attribution, for the page 
  data/factor-model/history.json     daily factor returns since the model starts and the monthly crowding history 
  factor-model-bank/v1/kf.json.gz    private cache of the parsed French files (refreshed weekly)
Starts nothing, logs no signal, asks no AI.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import bisect
import gzip
import io
import json
import math
import os
import time
import urllib.request
import zipfile

import boto3
from botocore.config import Config

import fm_build as B
import fm_math as M

ENGINE = "justhodl-factor-model"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/factor-model.json"
EXPOSURES = "data/factor-model/exposures.json"
STOCKS = "data/factor-model/stocks.json"
HISTORY = "data/factor-model/history.json"
BANK = "factor-model-bank/v1/"
KF_CACHE = BANK + "kf.json.gz"
STATE = BANK + "_state.json"
BOOK = "data/warm/factor-book/matrix/"
EOD = "data/warm/polygon-full/eod/%s.json.gz"
MARKET_MAP = "data/market-map.json"
STOCK_ORDER = "data/stock-order.json"
HF_BOOK = "data/crowding-board/hf-book.json"
PANEL = "data/warm/fundamentals-history/panel.json.gz"
KF_BASE = "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/"
KF_FILES = {"ff5": "F-F_Research_Data_5_Factors_2x3_daily_CSV.zip", "mom": "F-F_Momentum_Factor_daily_CSV.zip",
            "var": "Portfolios_Formed_on_VAR_CSV.zip", "beta": "Portfolios_Formed_on_BETA_CSV.zip"}
ET = ZoneInfo("America/New_York")
WORKERS = 48
BOOK_COLS = ("country", "mcap", "close", "price", "pb", "earnings_yield", "fcf_yield", "roe", "gross_margin",
             "debt_to_equity", "short_pct_float", "days_to_cover", "dollar_vol_20d")
SPANS = {"1m": 21, "3m": 63, "1y": 252}

SOURCES = [
    {"name": "Factor book (justhodl-bank-factors)", "what": "US common stocks, sector, market value, valuation and profitability ratios, short interest", "when": "daily 02:50 UTC"},
    {"name": "Daily bars of every US stock (justhodl-polygon-full)", "what": "split-adjusted closes since 2021-08-26", "when": "daily ~03:10 UTC"},
    {"name": "Fundamentals as filed with the SEC (justhodl-fundamentals-history)", "what": "book value, earnings, cash flow, margins, debt, by filing date", "when": "daily"},
    {"name": "Kenneth R. French Data Library, Dartmouth", "url": "https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library.html",
     "what": "Fama/French factors, momentum, portfolios by variance and by beta: the long record since 1963"},
    {"name": "S&P 500 market map and leaders list", "what": "S&P 500 members and market values; industry leaders", "when": "daily"},
]


def log(msg):
    print("[%s] %s" % (ENGINE, msg), flush=True)


_S3 = None


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(max_pool_connections=WORKERS + 8, retries={"max_attempts": 4, "mode": "adaptive"}))
    return _S3


def get_json(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    try:
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(key, doc, gz=False, max_age=1800):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    s3().put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def rnd(x, p=4):
    if x is None or not isinstance(x, (int, float)) or not math.isfinite(x):
        return None
    return round(x, p)


def flag(v):
    return v is True or v == 1 or v == "true"


# ------------------------------------------------------------------------------------------------- inputs
def load_book():
    idx = get_json(BOOK + "index.json.gz") or {}
    syms = idx.get("symbols") or []
    ident = idx.get("identity") or {}
    cols = {}

    def one(c):
        v = get_json(BOOK + "cols/%s.json.gz" % c)
        return c, v if isinstance(v, list) and len(v) == len(syms) else None

    with ThreadPoolExecutor(max_workers=len(BOOK_COLS)) as pool:
        for c, v in pool.map(one, BOOK_COLS):
            if v is not None:
                cols[c] = v
    return syms, ident, cols, idx.get("as_of")


def pick_universe(syms, ident, cols):
    """US common stocks worth at least MIN_CAP with a sector the model knows."""
    caps = cols.get("mcap") or []
    scale = 1.0
    if "AAPL" in syms:
        a = caps[syms.index("AAPL")]
        if isinstance(a, (int, float)) and 0 < a < 1e8:
            scale = 1e6                      # the column is in millions
    out = []
    for k, t in enumerate(syms):
        g = lambda name: (ident.get(name) or [None] * len(syms))[k]  # noqa: E731
        if not flag(g("is_common")):
            continue
        if any(flag(g(f)) for f in ("is_etf", "is_otc", "is_adr", "is_fund", "is_preferred", "is_warrant_unit", "is_shell", "is_debt_or_structured")):
            continue
        country = (cols.get("country") or [None] * len(syms))[k]
        if country and str(country).upper() not in ("US", "USA", "UNITED STATES"):
            continue
        sec = B.sector_of(g("sector"))
        mc = caps[k] if k < len(caps) else None
        if not sec or not isinstance(mc, (int, float)) or mc * scale < B.MIN_CAP:
            continue
        row = {"t": t, "name": g("name"), "sector": sec, "industry": g("industry"), "mcap": mc * scale}
        for c in ("pb", "earnings_yield", "fcf_yield", "roe", "gross_margin", "debt_to_equity", "short_pct_float", "days_to_cover", "dollar_vol_20d"):
            v = (cols.get(c) or [None] * len(syms))[k]
            row[c] = v if isinstance(v, (int, float)) and math.isfinite(v) else None
        out.append(row)
    return out


def bar_day(t):
    if isinstance(t, (int, float)):
        return datetime.fromtimestamp(t / 1000.0, ET).date().isoformat()
    s = str(t)
    return s[:10] if len(s) >= 10 else None


def load_prices(tickers):
    def one(t):
        doc = get_json(EOD % t)
        if not isinstance(doc, dict):
            return t, None
        f = doc.get("fields") or ["t", "o", "h", "l", "c", "v", "vw", "n"]
        it, ic = f.index("t"), f.index("c")
        rows = []
        for r in doc.get("rows") or []:
            try:
                d, c = bar_day(r[it]), float(r[ic])
            except Exception:  # noqa: BLE001
                continue
            if d and c > 0:
                rows.append((d, c))
        rows.sort()
        dedup = {}
        for d, c in rows:
            dedup[d] = c
        return t, sorted(dedup.items())

    out = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for t, rows in pool.map(one, tickers):
            if rows and len(rows) >= 60:
                out[t] = rows
    return out


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl research; factor model)"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def load_kf():
    """Parsed French files; refetched when the cache is a week old, the cache kept when Dartmouth does not answer."""
    cache = get_json(KF_CACHE) or {}
    fresh = cache.get("fetched_at") and cache["fetched_at"] > (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    if fresh and cache.get("files"):
        return cache, []
    notes = []
    files = dict(cache.get("files") or {})
    got = 0
    for key, name in KF_FILES.items():
        try:
            z = zipfile.ZipFile(io.BytesIO(http(KF_BASE + name)))
            text = z.read(z.namelist()[0]).decode("latin-1")
            cols, rows = B.parse_kf(text)
            if len(rows) > 100:
                files[key] = rows
                got += 1
            else:
                notes.append("French file %s parsed to %d rows" % (key, len(rows)))
        except Exception as e:  # noqa: BLE001
            notes.append("French file %s not fetched (%s); cached copy used" % (key, type(e).__name__))
    doc = {"fetched_at": datetime.now(timezone.utc).isoformat() if got else cache.get("fetched_at"), "files": files}
    if got:
        put_json(KF_CACHE, doc, gz=True, max_age=60)
    return doc, notes


# ------------------------------------------------------------------------------------------------- the run
def lambda_handler(event, context):
    t0 = time.time()
    notes = []
    syms, ident, cols, book_as_of = load_book()
    uni = pick_universe(syms, ident, cols)
    log("universe %d stocks from a book of %d" % (len(uni), len(syms)))
    if len(uni) < 300:
        raise RuntimeError("factor book gave only %d stocks" % len(uni))
    info = {u["t"]: u for u in uni}
    prices = load_prices(list(info))
    log("prices for %d stocks (%.0fs)" % (len(prices), time.time() - t0))
    panel_doc = get_json(PANEL) or {}
    panel = panel_doc.get("tickers") if isinstance(panel_doc, dict) else {}
    panel = panel if isinstance(panel, dict) else {}
    spell = lambda t: t.replace(".", "-").replace("/", "-").upper()  # noqa: E731

    cal = B.calendar(prices)
    n = len(cal)
    ci = {d: i for i, d in enumerate(cal)}
    C, R, close_now, caps_now, sector = {}, {}, {}, {}, {}
    for t, rows in prices.items():
        c = B.align(rows, ci, n)
        j, last = B.last_close(c, n - 1, back=10)
        if last is None:
            continue
        C[t] = c
        R[t] = B.day_returns(c)
        close_now[t] = last
        caps_now[t] = info[t]["mcap"]
        sector[t] = info[t]["sector"]
    tickers = sorted(C, key=lambda t: -caps_now[t])
    mkt = B.market_returns(R, C, caps_now, close_now, n)
    me = [i for i in B.month_ends(cal) if i >= B.LOOKBACK]
    idxs = me + [n - 1]
    stats = {t: B.stock_stats(R[t], C[t], mkt, idxs) for t in tickers}
    log("calendar %s..%s (%d sessions), %d month ends, stats done (%.0fs)" % (cal[0], cal[-1], n, len(me), time.time() - t0))

    book = {t: info[t] for t in tickers}
    snaps = [(i, B.snapshot(tickers, sector, C, stats, i, cal[i], caps_now, close_now, panel, spell)) for i in me]
    now = B.snapshot(tickers, sector, C, stats, n - 1, cal[n - 1], caps_now, close_now, panel, spell, book=book)
    del stats
    log("snapshots %d + today's (%d stocks) (%.0fs)" % (len(snaps), len(now.tickers), time.time() - t0))

    frows, days, resid = B.run_regressions(cal, snaps, R, mkt)
    if len(frows) < 120:
        raise RuntimeError("only %d sessions of factor returns" % len(frows))
    log("factor returns %s..%s (%d sessions) (%.0fs)" % (days[0], days[-1], len(days), time.time() - t0))

    cov = M.ewma_cov(frows, B.COV_HL)
    cov_a = [[v * 252.0 for v in row] for row in cov]
    spec = B.spec_vols(resid, days, sector, now)
    P = len(B.FACTORS)
    series = [[row[j] for row in frows] for j in range(P)]

    kf, kf_notes = load_kf()
    notes += kf_notes
    kfiles = kf.get("files") or {}
    long_rec, kf_monthly = {}, {}
    for st in ["market"] + B.STYLE_IDS:
        mon = B.to_monthly(B.kf_series(kfiles, st))
        if len(mon) < 120:
            notes.append("no long record for %s" % st)
            continue
        kf_monthly[st] = mon
        long_rec[st] = B.long_record(mon)

    # ------------------------------------------------------------------ factor table
    factors = []
    sd_idx = {d: k for k, d in enumerate(days)}
    for j, fid in enumerate(B.FACTORS):
        rets = series[j]
        w = B.windows(days, rets)
        row = {"id": fid, "name": B.FACTOR_NAMES[j], "kind": "market" if j == 0 else ("sector" if fid.startswith("sec:") else "style"),
               "ret": {k: rnd(v, 5) for k, v in w.items()}, "vol_63d": rnd(B.rolling_vol(rets), 4),
               "vol_model": rnd(math.sqrt(max(cov_a[j][j], 0.0)), 4)}
        if fid in B.STYLE_NOTE:
            row["note"] = B.STYLE_NOTE[fid]
        factors.append(row)

    # ------------------------------------------------------------------ own-model monthly vs French (a check)
    checks = {}
    for st in B.STYLE_IDS + ["market"]:
        j = B.FACTORS.index(st)
        own = B.to_monthly(list(zip(days, series[j])))
        ref = dict(kf_monthly.get(st) or [])
        pairs = [(r, ref[m]) for m, r in own if m in ref]
        if len(pairs) >= 12:
            xs, ys = [a for a, _ in pairs], [b for _, b in pairs]
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            sxy = sum((a - mx) * (b - my) for a, b in pairs)
            sx = math.sqrt(sum((a - mx) ** 2 for a in xs))
            sy = math.sqrt(sum((b - my) ** 2 for b in ys))
            checks[st] = {"months": len(pairs), "corr": rnd(sxy / (sx * sy), 3) if sx and sy else None}

    # ------------------------------------------------------------------ crowding
    hf = get_json(HF_BOOK) or {}
    hf_quarters = [q for q in (hf.get("quarters") or []) if isinstance(q, dict) and isinstance(q.get("weights"), dict)]
    short_pct = {t: info[t].get("short_pct_float") for t in now.tickers}
    snap_days = [cal[i] for i, _ in snaps]
    crowd, crowd_hist = [], {}
    for st in B.STYLE_IDS:
        j = B.FACTORS.index(st)
        rets = series[j]
        hist = []
        for k, (i, sn) in enumerate(snaps):
            hi = bisect.bisect_right(days, cal[i])
            vs = B.value_spread(sn, st)
            co = B.comomentum(sn, st, resid, hi - 63, hi) if hi >= 63 else None
            vol = B.rolling_vol(rets[:hi]) if hi >= 63 else None
            run = B.trailing(rets[:hi], 252) if hi >= 252 else None
            hist.append({"day": cal[i], "vs": vs, "co": co, "vol": vol, "run": run})
        hi = len(days)
        cur = {"day": days[-1], "vs": B.value_spread(now, st), "co": B.comomentum(now, st, resid, hi - 63, hi),
               "vol": B.rolling_vol(rets), "run": B.trailing(rets, 252)}
        kf_run = (long_rec.get(st) or {}).get("_run12") or []

        def parts_at(h, upto):
            past = upto
            vs_p = M.percentile_rank(h["vs"], [x["vs"] for x in past], 12)
            co_p = M.percentile_rank(h["co"], [x["co"] for x in past], 12)
            vol_p = M.percentile_rank(h["vol"], [x["vol"] for x in past], 12)
            run_p = M.percentile_rank(h["run"], kf_run, 60) if kf_run else M.percentile_rank(h["run"], [x["run"] for x in past], 12)
            return {"cheapness": None if vs_p is None else round(100 - vs_p, 1), "together": co_p, "swings": vol_p, "run": run_p}

        series_hist = []
        for k, h in enumerate(hist):
            p = parts_at(h, hist[:k + 1])
            sc = B.crowding_score(p)
            if sc is not None:
                series_hist.append([h["day"], sc])
        parts = parts_at(cur, hist + [cur])
        # hedge funds' lean into the style, quarter by quarter
        tilts = []
        snap_month = {cal[i][:7]: sn for i, sn in snaps}
        for q in hf_quarters:
            qd = q.get("period") or ""
            sn = snap_month.get(qd[:7])
            tv = B.hf_tilt(sn, st, q["weights"]) if sn else None
            if tv is not None:
                tilts.append([qd, round(tv, 3)])
        hf_now = None
        if hf_quarters and isinstance(hf_quarters[-1].get("weights"), dict):
            hf_now = B.hf_tilt(now, st, hf_quarters[-1]["weights"])
        if hf_now is not None and tilts:
            parts["hedge_funds"] = M.percentile_rank(hf_now, [v for _, v in tilts] + [hf_now], 4)
        score = B.crowding_score(parts)
        crowd.append({"id": st, "name": dict(B.STYLES)[st], "score": score, "level": B.level(score), "parts": parts,
                      "raw": {"value_spread": rnd(cur["vs"], 3), "comomentum": rnd(cur["co"], 3), "vol_63d": rnd(cur["vol"], 4),
                              "run_12m": rnd(cur["run"], 4), "short_spread_pts": rnd(B.short_spread(now, st, short_pct), 2),
                              "hf_tilt": rnd(hf_now, 3)},
                      "hf_tilts": tilts, "history": series_hist[-60:]})
        crowd_hist[st] = series_hist
    crowd.sort(key=lambda c: -(c["score"] if c["score"] is not None else -1))

    # ------------------------------------------------------------------ S&P 500
    mm = get_json(MARKET_MAP) or {}
    spx_w = {}
    for tile in mm.get("tiles") or []:
        t, mc = tile.get("t"), tile.get("mc")
        if not t or not isinstance(mc, (int, float)) or mc <= 0:
            continue
        for cand in (t, t.replace("-", "."), t.replace(".", "-")):
            if cand in now.pos:
                spx_w[cand] = float(mc)
                break
    order = get_json(STOCK_ORDER) or {}
    leaders = [x if isinstance(x, str) else (x or {}).get("t") for x in order.get("leaders") or []]
    leaders = set(t for t in leaders if t)
    spx = None
    if spx_w:
        x, held = B.portfolio_exposure(spx_w, now)
        tot = sum(spx_w.values())
        sv = sum((w / tot) ** 2 * (spec.get(t) or 0.0) ** 2 for t, w in spx_w.items())
        rs = B.risk_split(x, cov_a, sv) if x else None
        spx = {"members": len(spx_w), "held_share": rnd(held / tot, 3), "exposure": {s: rnd(x[B.FACTORS.index(s)], 3) for s in B.STYLE_IDS} if x else None,
               "sectors": {s: rnd(x[1 + k], 4) for k, s in enumerate(B.SECTORS)} if x else None}
        if rs:
            spx.update({"vol": rnd(rs["total_vol"], 4), "factor_share": rnd(rs["factor_share"], 3),
                        "contrib": {k: rnd(v, 4) for k, v in B.group_contrib(rs["contrib"]).items()}})
        # the S&P 500's tilt month by month (today's members, each month's exposures)
        tilt_hist = []
        for i, sn in snaps + [(n - 1, now)]:
            xx, _ = B.portfolio_exposure(spx_w, sn)
            if xx:
                tilt_hist.append([cal[i]] + [rnd(xx[B.FACTORS.index(s)], 3) for s in B.STYLE_IDS])
        spx["tilt_history"] = tilt_hist

    # ------------------------------------------------------------------ every stock
    snaps_from = [(cal[i + 1] if i + 1 < n else cal[i], sn) for i, sn in snaps]
    starts = [d for d, _ in snaps_from]
    stocks = []
    exp_rows = {}
    keep_days = days[-252:]
    for t in now.tickers:
        row_now = now.row(t)
        sv = spec.get(t)
        rs = B.risk_split(row_now, cov_a, (sv or 0.0) ** 2) if sv else None
        # exposures each session used (the snapshot in force), and returns, over the last year
        rows_by_day, rets = [], []
        for d in keep_days:
            k = bisect.bisect_right(starts, d) - 1
            rows_by_day.append(snaps_from[k][1].row(t) if k >= 0 else None)
            rets.append(R[t][ci[d]])
        att = B.attribution(rows_by_day, rets, frows[-len(keep_days):], list(SPANS.values()))
        k = now.pos[t]
        u = info[t]
        rec = {"t": t, "n": u.get("name"), "s": B.SECTORS.index(sector[t]), "mc": rnd(caps_now[t] / 1e9, 2),
               "x": [rnd(now.styles[s][k], 3) for s in B.STYLE_IDS], "sv": rnd(sv, 4),
               "sp": 1 if t in spx_w else 0, "ld": 1 if t in leaders else 0}
        if rs:
            g = B.group_contrib(rs["contrib"])
            rec.update({"tv": rnd(rs["total_vol"], 4), "fs": rnd(rs["factor_share"], 3),
                        "rc": [rnd(g["market"], 3), rnd(g["sectors"], 3)] + [rnd(g[s], 3) for s in B.STYLE_IDS]})
        if att:
            rec["a"] = {name: [rnd(att[span][p], 4) for p in ["total", "market", "sector"] + B.STYLE_IDS + ["specific"]]
                        for name, span in SPANS.items() if span in att}
        stocks.append(rec)
        exp_rows[t] = [B.SECTORS.index(sector[t]), rnd(caps_now[t] / 1e9, 2), rnd(sv, 4)] + [rnd(now.styles[s][k], 4) for s in B.STYLE_IDS]
    stocks.sort(key=lambda r: (-r["sp"], -r["ld"], -(r["mc"] or 0)))

    # ------------------------------------------------------------------ outputs
    corr = M.corr_from_cov(cov)
    as_of = days[-1]
    gen = datetime.now(timezone.utc).isoformat()
    style_j = [B.FACTORS.index(s) for s in ["market"] + B.STYLE_IDS]
    cumser = {}
    for j in style_j:
        g = 1.0
        pts = []
        for d, r in zip(days, series[j]):
            g *= 1.0 + r
            pts.append(round(g, 4))
        cumser[B.FACTORS[j]] = pts
    movers = sorted((f for f in factors if f["kind"] == "style"), key=lambda f: -abs(f["ret"].get("1m") or 0))
    top_crowd = crowd[0] if crowd and crowd[0]["score"] is not None else None
    lines = []
    if movers:
        m0 = movers[0]
        lines.append("%s is the biggest style move of the past month: %+.1f%% (long minus short)." % (m0["name"], 100 * (m0["ret"].get("1m") or 0)))
    if top_crowd:
        lines.append("Most crowded style: %s, score %.0f of 100 (%s)." % (top_crowd["name"], top_crowd["score"], top_crowd["level"].lower()))
    if spx and spx.get("exposure"):
        big = max(spx["exposure"].items(), key=lambda kv: abs(kv[1] or 0))
        lines.append("The S&P 500 leans %s on %s (%+.2f standard deviations against the whole market)." % (
            "toward" if (big[1] or 0) > 0 else "away from", dict(B.STYLES)[big[0]].lower(), big[1] or 0))
    long_out = {k: {kk: vv for kk, vv in v.items() if not kk.startswith("_")} for k, v in long_rec.items()}
    for st in long_out:
        long_out[st]["what"] = B.KF_NOTE.get(st)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": gen, "as_of": as_of, "book_as_of": book_as_of,
        "ask": "Khalid, 2026-12-17: a Barra-style factor risk model (value, momentum, size, quality, low volatility, sectors), daily factor returns, exposures per stock, factor crowding",
        "summary": lines,
        "model": {"stocks": len(now.tickers), "min_cap_usd": B.MIN_CAP, "from": days[0], "to": days[-1], "sessions": len(days),
                  "snapshots": len(snaps), "factors": B.FACTORS, "factor_names": B.FACTOR_NAMES, "styles": [{"id": s, "name": nm, "note": B.STYLE_NOTE[s]} for s, nm in B.STYLES],
                  "sectors": B.SECTORS, "cov_half_life": B.COV_HL, "spec_half_life": B.SPEC_HL,
                  "coverage": {"value_inputs": now.cover.get("value"), "quality_inputs": now.cover.get("quality")},
                  "method": ["Exposures: characteristics standardised every month end (cap-weighted mean 0, standard deviation 1, capped at 3); missing ones take the sector median.",
                             "Factor returns: one regression per session across the stocks, weighted by the square root of market value; market + 11 sectors (summing to zero) + 6 styles.",
                             "Risk: factor covariance weighted toward recent sessions (half-life 90), specific risk half-life 60 pulled a quarter of the way to its sector's level.",
                             "Fundamentals as first filed with the SEC, so a past month sees only what was public then. Market value in the past = today's value scaled by the close.",
                             "Today's stocks only: companies that delisted before today are not in the past months (survivorship), so the own-model history since 2022 flatters losers' factors a little; the long record since 1963 has no such gap."],
                  "check_vs_french": checks},
        "factors": factors,
        "cumulative": {"days": days, "series": cumser},
        "correlation": {"factors": [B.FACTORS[j] for j in style_j], "matrix": [[rnd(corr[a][b], 3) for b in style_j] for a in style_j]},
        "crowding": crowd,
        "crowding_rule": "0-100: the average of how dear the long side has become against the short side (valuation spread, inverted), how tightly the stocks on each side move together (comomentum), how hard the factor swings (63-session volatility), how far it has run over 12 months (against the long record since 1963 where French keeps the factor) and how much the hedge funds' 13F long book leans in. 70+ crowded, 58-70 getting crowded, 30-42 light, under 30 uncrowded.",
        "sp500": spx,
        "long_record": long_out,
        "files": {"exposures": EXPOSURES, "stocks": STOCKS, "history": HISTORY},
        "sources": SOURCES, "notes": notes,
    }
    exposures = {
        "engine": ENGINE, "version": VERSION, "generated_at": gen, "as_of": as_of, "schema": "factor-model-exposures.v1",
        "how_to_use": "Portfolio exposure x = sum of weight * row (market 1, own sector 1, styles as given). Variance per year = x' cov_annual x + sum weight^2 * specific_vol^2. Rows: [sector index, market value $bn, specific vol per year, " + ", ".join(B.STYLE_IDS) + "].",
        "factors": B.FACTORS, "factor_names": B.FACTOR_NAMES, "sectors": B.SECTORS, "styles": B.STYLE_IDS,
        "row_fields": ["sector", "mcap_bn", "specific_vol"] + B.STYLE_IDS,
        "cov_annual": [[float("%.6g" % v) for v in row] for row in cov_a],
        "stocks": exp_rows,
    }
    history = {"engine": ENGINE, "generated_at": gen, "as_of": as_of, "factors": B.FACTORS, "days": days,
               "returns": [[rnd(v, 6) for v in row] for row in frows], "crowding": crowd_hist}
    stocks_doc = {"engine": ENGINE, "generated_at": gen, "as_of": as_of, "styles": B.STYLE_IDS, "sectors": B.SECTORS,
                  "fields": {"x": B.STYLE_IDS, "rc": ["market", "sectors"] + B.STYLE_IDS, "a": ["total", "market", "sector"] + B.STYLE_IDS + ["specific"]},
                  "rule": "S&P 500 members first, then the industry leaders, each largest first", "stocks": stocks}
    sizes = {
        DOCUMENT: put_json(DOCUMENT, doc),
        EXPOSURES: put_json(EXPOSURES, exposures),
        STOCKS: put_json(STOCKS, stocks_doc),
        HISTORY: put_json(HISTORY, history),
    }
    state = {"version": VERSION, "ran_at": gen, "seconds": round(time.time() - t0, 1), "stocks": len(now.tickers), "sessions": len(days), "sizes": sizes, "notes": notes}
    put_json(STATE, state, max_age=60)
    log("done: %d stocks, %d sessions, %.0fs" % (len(now.tickers), len(days), time.time() - t0))
    return {"ok": True, **state, "summary": lines}
