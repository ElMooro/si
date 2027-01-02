"""justhodl-theme-heat - the hottest investing themes: which themes, funds and stocks are gaining momentum, attention and
fund inflows, ranked on one heat score, with the score tested on history.

Khalid, 2026-12-21: "I dont know if i have an engine for theme: which basically pick the hottest theme and etf thats
gaining momentum and atrraction and huge etf inflows and . It would also have a hearmap that would rank the etfs and
stocks based on that".

Reads (no paid source is added):
  * daily bars (close, volume) of every theme fund, its stocks and the S&P 500 through the site's data proxy (/yf-ohlc:
    the warehouse first, Yahoo for ^indexes) - the same bars chart.html draws; kept closes in the engine's private bank
    (theme-heat-bank/v1/, not public) are used when a read fails, and the document says so
  * data/etf-universe/funds.json, data/etf-universe/f/<FUND>.json (fund assets, daily net creations from the issuers'
    own shares and NAV, newest holdings) and data/etf-universe/stocks.json (each stock's look-through fund flows)
    - published by justhodl-etf-universe from the ETF bank, ETF Global and FMP files already in the system
  * Wikipedia page views (wikimedia.org REST API, free, no key) for each theme's articles: readership since July 2015

Writes data/theme-heat.json (today's ranking, record, method), data/theme-heat/history.json (monthly lines and heat
since 1996), data/theme-heat/stocks.json, data/theme-heat/etfs.json, data/theme-heat/lookup.json (theme strength per
ticker, for other engines) and data/theme-heat/_state.json. Starts nothing, sends nothing, logs no signal.

1.2.0 (Khalid, 2026-12-30: "when i click on any theme on this map it should show me the stocks and etfs affected the most ..." and "add a
section for hottest stocks ... from hottest themes and also vice versa"): data/theme-heat/moves.json - every stock and fund of every theme
with its change over a day, week, month, quarter and year - and data/theme-heat/hot-stocks.json, from the daily bank of every US listing
(justhodl-polygon-eod), the ETF universe's full holdings and the strength desk's list of stocks (S3 only; rules in th_moves). Every change is
held against the private Sharadar bank, whose figures are never written out. They come after everything else and can never stop it.
Events: {} | {"dry": true} | {"only": "moves"} (those two files alone, from the bars and heat of the last full run)
"""
from __future__ import annotations
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import strict_test as S
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request

import th_build as B
import th_moves as M
from th_catalog import BENCH, THEMES

ENGINE = "justhodl-theme-heat"
VERSION = "1.2.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/theme-heat.json"
HIST = "data/theme-heat/history.json"
STOCKS = "data/theme-heat/stocks.json"
ETFS = "data/theme-heat/etfs.json"
LOOKUP = "data/theme-heat/lookup.json"
MOVES = "data/theme-heat/moves.json"
HOTS = "data/theme-heat/hot-stocks.json"
HOT_RECORD = "data/theme-heat/stock-record.json"       # the history test of stock heat (ops 19503): aggregates only
HOT_BOOK = "theme-heat-bank/v1/hot-days.json.gz"
RAW_BANK = "theme-heat-bank/v1/stock-raw.json.gz"       # the theme stocks' own measures, the yardstick for every other stock
EOD_ROOT = "data/warm/polygon-full/eod/"
LINES = "data/warm/etf-universe/holdings/%s.json.gz"
DIRECTORY = "data/strength-wide.json"
STOCK_DOC = "data/etf-universe/s/%s.json"               # what came into a stock through the funds that hold it, 1 day to 1 year
RETAIL = "data/retail-flow.json"
SECOND = "sharadar-bank/%s/d/%s/%s.json.gz"             # read to check, never published
STATE = "data/theme-heat/_state.json"
BANK = "theme-heat-bank/v1/bars.json.gz"
WIKI_BANK = "theme-heat-bank/v1/wiki.json.gz"
FUNDS = "data/etf-universe/funds.json"
FUND_DOC = "data/etf-universe/f/%s.json"
STOCKS_IN = "data/etf-universe/stocks.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
WIKI = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/%s/%s/%s/%s"
UA = "JustHodlThemeHeat/1.0 (justhodl.ai; personal research)"
HOLD_TOP = 15
FUND_SET = {e for th in THEMES for e in th["etfs"]} | set(BENCH["funds"])
TICK = re.compile(r"^[A-Z]{1,5}([.\-][AB])?$")
SOURCE = [
    {"name": "JustHodl data proxy (warehouse, then Yahoo Finance)", "url": "https://justhodl.ai/chart.html",
     "note": "Daily closes and volume of every theme fund, its stocks and the S&P 500: the same bars the chart draws."},
    {"name": "Fund issuers' own shares outstanding and NAV, ETF Global and FMP (through justhodl-etf-universe)",
     "url": "https://justhodl.ai/institutional-money.html",
     "note": "Net creations = change in shares outstanding x NAV, each day; holdings as the issuer last published them."},
    {"name": "Wikipedia page views (Wikimedia REST API)", "url": "https://wikimedia.org/api/rest_v1/",
     "note": "Readers of each theme's Wikipedia articles, people only (bots left out), monthly since July 2015 and daily."},
]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(url, timeout=60, tries=1):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 404:
                raise
            time.sleep(1.5 * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.0 * (k + 1))
    raise last


def read_s3(client, key, gz=False):
    raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if gz or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, max_age=900):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, default=_num).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                      CacheControl="max-age=%d" % max_age)


def _num(o):
    raise TypeError(type(o).__name__)


def day(ts):
    return datetime.fromtimestamp(ts / 1000 if ts > 1e11 else ts, tz=timezone.utc).strftime("%Y-%m-%d")


def fetch_bars(sym, again="", held=None):
    q = again or ("&nowarehouse=1" if sym.startswith("^") or sym.endswith("=F") else "")
    try:
        js = get_json("%s/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (PROXY, urllib.parse.quote(sym), q), timeout=45)
        rows = []
        for b in js.get("bars") or js.get("data") or []:
            if isinstance(b, dict):
                t, c, v = b.get("time") or b.get("t"), b.get("close") or b.get("c"), b.get("value", b.get("volume"))
            else:
                t, c, v = b[0], b[4] if len(b) > 4 else b[-1], b[5] if len(b) > 5 else None
            if t is not None and c is not None:
                rows.append((day(t) if isinstance(t, (int, float)) else str(t)[:10], c, v))
        rows = B.clean_daily(rows)
        old = (datetime.now(timezone.utc) - timedelta(days=8)).strftime("%Y-%m-%d")
        if rows and rows[-1][0] < old and not q:     # a stopped bank: ask for the provider's own bars once
            return fetch_bars(sym, "&nowarehouse=1", rows)
        if held and (not rows or rows[-1][0] <= held[-1][0]):
            rows = held
        if sym in FUND_SET:
            rows, _ = B.split_fix(rows)    # funds only: a stock can truly halve in a day
        if len(rows) < 30:
            return sym, None, "%d bars" % len(rows)
        return sym, rows, "proxy"
    except Exception as e:  # noqa: BLE001
        if held and len(held) >= 30:
            return sym, held, "proxy"
        return sym, None, str(e)[:80]


def fetch_wiki(art, start_month, end_month, start_day, end_day, months=True, days=True):
    out = {"m": None, "d": None}
    a = urllib.parse.quote(art, safe="")
    if months:
        try:
            js = get_json(WIKI % (a, "monthly", start_month, end_month), timeout=30, tries=4)
            out["m"] = {i["timestamp"][:4] + "-" + i["timestamp"][4:6]: i["views"] for i in js.get("items") or []}
        except Exception:  # noqa: BLE001
            pass
    if days:
        try:
            js = get_json(WIKI % (a, "daily", start_day, end_day), timeout=30, tries=4)
            out["d"] = [[i["timestamp"][:4] + "-" + i["timestamp"][4:6] + "-" + i["timestamp"][6:8], i["views"]] for i in js.get("items") or []]
        except Exception:  # noqa: BLE001
            pass
    return art, out


def columnar(doc):
    cols = doc.get("columns") or []
    return [dict(zip(cols, r)) for r in doc.get("rows") or []]


def tick_norm(t):
    t = (t or "").strip().upper().replace("/", ".")
    if not TICK.match(t):
        return None
    return t.replace(".", "-")


def series_flows(series, end_back=0):
    """sums of daily net creations over the last 5 / 20 / 60 sessions, ending end_back sessions ago, and assets then"""
    rows = [r for r in series or [] if isinstance(r, list) and len(r) >= 4 and r[1] is not None and B.plausible(r)]
    if end_back:
        rows = rows[:-end_back] if len(rows) > end_back else []
    if not rows:
        return {}
    def tot(n):
        part = rows[-n:]
        if len(part) < n * 0.8:
            return None
        return sum((r[1] or 0) for r in part)
    last = rows[-1]
    aum = (last[2] or 0) * (last[3] or 0) if last[2] and last[3] else None
    return {"w5": tot(5), "w20": tot(20), "w60": tot(60), "aum": aum, "as_of": last[0],
            "run": B.run_length([(r[0], r[1]) for r in rows])}


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    if event.get("only") == "moves":
        return moves_alone(client, bool(event.get("dry")))
    notes = {}
    # ---- funds, holdings, stock look-through
    funds = {f["t"]: f for f in columnar(read_s3(client, FUNDS))}
    try:
        stock_rows = {r["t"]: r for r in columnar(read_s3(client, STOCKS_IN))}
    except Exception as e:  # noqa: BLE001
        stock_rows = {}
        notes["stocks.json"] = type(e).__name__
    etf_set = sorted({e for th in THEMES for e in th["etfs"]} | set(BENCH["funds"]))

    def fund_doc(t):
        try:
            return t, read_s3(client, FUND_DOC % t)
        except Exception:  # noqa: BLE001
            return t, None
    fdocs = {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for t, d in pool.map(fund_doc, etf_set):
            if d:
                fdocs[t] = d
    members = {}
    for th in THEMES:
        names = [x for x in th["basket"]]
        weights = {}
        for e in th["etfs"]:
            h = (fdocs.get(e) or {}).get("holdings") or {}
            cols = h.get("columns") or []
            if "ticker" not in cols:
                continue
            it, iw = cols.index("ticker"), cols.index("weight_pct") if "weight_pct" in cols else None
            for row in (h.get("rows") or [])[:40]:
                tk = tick_norm(row[it])
                if tk and tk not in etf_set:
                    w = row[iw] if iw is not None and isinstance(row[iw], (int, float)) else 0
                    weights[tk] = max(weights.get(tk, 0), w)
        top = [k for k, _ in sorted(weights.items(), key=lambda kv: -kv[1])][:HOLD_TOP]
        for k in top:
            if k not in names:
                names.append(k)
        members[th["id"]] = {"names": names, "weights": weights}
    syms = sorted({BENCH["index"], BENCH["fund"]} | set(etf_set) | {n for m in members.values() for n in m["names"]}
                  | {th["proxy"] for th in THEMES if th.get("proxy")})
    # ---- bars
    try:
        bank = read_s3(client, BANK, gz=True)
    except Exception:  # noqa: BLE001
        bank = {}
    daily, src = {}, {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for sym, rows, how in pool.map(fetch_bars, syms):
            if rows:
                daily[sym], src[sym] = rows, how
            elif bank.get(sym):
                b = bank[sym]
                daily[sym] = [tuple(r) for r in b.get("d") or []]
                src[sym] = "bank"
                notes[sym] = "kept bars to %s (%s)" % (b.get("at"), how)
            else:
                notes[sym] = how
    if BENCH["index"] not in daily:
        raise RuntimeError("S&P 500 bars missing: %s" % notes.get(BENCH["index"]))
    monthly = {}
    for sym, rows in daily.items():
        if src.get(sym) == "bank":
            monthly[sym] = {k: v for k, v in (bank[sym].get("m") or {}).items()}
        else:
            monthly[sym] = B.to_monthly(rows)
    spx_rows = daily[BENCH["index"]]
    last_day = spx_rows[-1][0]
    cur_month = last_day[:7]
    # a month is complete once a later month has started; the running month is left out of the history test
    spx_m = {k: v[0] for k, v in monthly[BENCH["index"]].items() if k < cur_month}
    # ---- Wikipedia
    try:
        wbank = read_s3(client, WIKI_BANK, gz=True)
    except Exception:  # noqa: BLE001
        wbank = {}
    arts = sorted({a for th in THEMES for a in th["wiki"]})
    today = datetime.strptime(last_day, "%Y-%m-%d")
    end_m = (datetime.strptime(cur_month + "-01", "%Y-%m-%d")).strftime("%Y%m%d") + "00"
    prev_month = B.add_months(cur_month, -1)
    yday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    wiki = {}
    for art in arts:
        old = wbank.get(art) or {}
        m, dd = old.get("m"), old.get("d") or []
        need_m = not m or max(m) < prev_month
        last_d = dd[-1][0] if dd else None
        need_d = not last_d or last_d < yday
        if need_m or need_d:
            start_d = (datetime.strptime(last_d, "%Y-%m-%d") - timedelta(days=3)).strftime("%Y%m%d") if last_d else (today - timedelta(days=460)).strftime("%Y%m%d")
            _, w = fetch_wiki(art, "2015070100", end_m, start_d, yday.replace("-", ""), months=need_m, days=need_d)
            if need_m and w["m"]:
                m = w["m"]
            if need_d and w["d"]:
                merged = {x[0]: x[1] for x in dd}
                merged.update({x[0]: x[1] for x in w["d"]})
                dd = [[k, merged[k]] for k in sorted(merged)][-460:]
            if (need_m and not w["m"]) or (need_d and not w["d"]):
                notes["wiki:" + art] = "kept" if (m or dd) else "not read"
            time.sleep(0.2)
        wiki[art] = {"m": m, "d": dd}
    # ---- monthly panel (history)
    lines, vols, wsurge, etf_ms = {}, {}, {}, {}
    for th in THEMES:
        etf_m = [{k: v for k, v in monthly[e].items() if k < cur_month} for e in th["etfs"] if e in monthly]
        bas_m = [{k: v for k, v in monthly[n].items() if k < cur_month} for n in th["basket"] if n in monthly]
        prox = th.get("proxy")
        prox_m = {k: v for k, v in monthly[prox].items() if k < cur_month} if prox and prox in monthly else None
        lines[th["id"]] = B.theme_line(etf_m, bas_m, prox_m)
        etf_ms[th["id"]] = etf_m
        vsrc = bas_m if len(bas_m) >= 3 else etf_m
        vols[th["id"]] = B.vol_surge_monthly(vsrc, min_names=3 if len(bas_m) >= 3 else 1)
        if th["wiki"]:
            tot = {}
            for a in th["wiki"]:
                for ym, v in (wiki.get(a, {}).get("m") or {}).items():
                    tot[ym] = tot.get(ym, 0) + v
            wsurge[th["id"]] = B.wiki_surge_monthly({k: v for k, v in tot.items() if k < cur_month})
    first = "1995-01"
    months = B.month_range(first, B.add_months(cur_month, -1))
    panel, fwd, panel_all, fwd_all = {}, {}, {}, {}
    kinds = {th["id"]: th["kind"] for th in THEMES}
    for ym in months:
        nxt = B.add_months(ym, 1)
        for th in THEMES:
            ln = lines[th["id"]]
            if ym not in ln:
                continue
            m = B.momentum_measures(ln, spx_m, ym)
            if m["m12_1"] is None:
                continue
            m["vol"] = vols[th["id"]].get(ym)
            row_f = (ln[nxt][0] / ln[ym][0] - 1) if nxt in ln else None
            panel_all.setdefault(ym, {})[th["id"]] = m
            fwd_all.setdefault(ym, {})[th["id"]] = row_f
            if th["kind"] == "theme":
                panel.setdefault(ym, {})[th["id"]] = m
                fwd.setdefault(ym, {})[th["id"]] = row_f
    train = [m for m in months if B.TEST_FROM <= m <= B.TRAIN_END]
    judge = [m for m in months if m >= B.JUDGE_FROM]
    variant, att_w, grid = B.pick_rule(panel, fwd, train)
    bt = B.backtest(panel, fwd, variant, att_w, train + judge)
    rec = {"rule": {"momentum": variant, "volume_weight": att_w, "top": B.TOP_N, "set": [B.TEST_FROM, B.TRAIN_END],
                    "judged": [B.JUDGE_FROM, judge[-1] if judge else None]},
           "set": B.period_stats(bt, B.TEST_FROM, B.TRAIN_END), "judged": B.period_stats(bt, B.JUDGE_FROM, "9999")}
    rec["verdict"] = B.verdict(rec["judged"])
    for k in ("set", "judged"):
        ks = [x for x in sorted(bt["top"]) if (x <= B.TRAIN_END if k == "set" else x >= B.JUDGE_FROM)]
        spx_r = []
        for x in ks:
            nx = B.add_months(x, 1)
            spx_r.append(spx_m[nx] / spx_m[x] - 1 if nx in spx_m and x in spx_m else 0.0)
        rec[k]["spx_ann_pct"] = B.ann(spx_r)
        rec[k]["top_worst_pct"] = B.drawdown([bt["top"][x] for x in ks])
        rec[k]["all_worst_pct"] = B.drawdown([bt["all"][x] for x in ks])
        rec[k]["spx_worst_pct"] = B.drawdown(spx_r)
    # each pillar alone, judged the same way (so the page can show what carries the score)
    alone = {}
    for name, v, a in (("momentum only (no attention)", variant, 0.0), ("trading volume only", "m3", 1.0), ("3-month momentum", "m3", 0.0),
                       ("6-month momentum", "m6", 0.0), ("12-1 month momentum", "m12_1", 0.0)):
        b2 = B.backtest(panel, fwd, v, a, train + judge)
        s1, s2 = B.period_stats(b2, B.TEST_FROM, B.TRAIN_END), B.period_stats(b2, B.JUDGE_FROM, "9999")
        alone[name] = {"set": s1, "judged": s2, "verdict": B.verdict(s2)}
    rec["alone"] = alone
    rec["grid"] = grid
    # coldest five: does a cold theme keep lagging?
    cold = {"spreads": {}, "top": {}, "all": {}}
    for ym in train + judge:
        rows = {k: r for k, r in (panel.get(ym) or {}).items() if fwd.get(ym, {}).get(k) is not None}
        if len(rows) < 10:
            continue
        sc = B.score_month(rows, variant, att_w)
        worst = sorted(sc, key=lambda k: sc[k])[:B.TOP_N]
        f = fwd[ym]
        a_all = sum(f[k] for k in sc) / len(sc)
        a_w = sum(f[k] for k in worst) / len(worst)
        cold["spreads"][ym], cold["top"][ym], cold["all"][ym] = a_w - a_all, a_w, a_all
    rec["coldest"] = {"set": B.period_stats(cold, B.TEST_FROM, B.TRAIN_END), "judged": B.period_stats(cold, B.JUDGE_FROM, "9999")}
    # strict test (2026-12-23, aws/shared/strict_test.py): the same rule after trading costs, and again on fund prices only
    try:
        rows_pub = [(ym, bt["picks"][ym], bt["top"][ym], bt["all"][ym]) for ym in sorted(bt["top"])]
        pub = S.strict_record(rows_pub, kind="theme", survivor="risk", set_from=B.TEST_FROM,
                              note="as published: before each theme's fund existed its line is today's basket of stocks")
        panel_f, fwd_f = {}, {}
        for th in THEMES:
            if th["kind"] != "theme":
                continue
            lf = B.fund_only_line(lines[th["id"]])
            if not lf:
                continue
            vf = B.vol_surge_monthly(etf_ms.get(th["id"]) or [], min_names=1)
            for ym in months:
                if ym not in lf:
                    continue
                m = B.momentum_measures(lf, spx_m, ym)
                if m["m12_1"] is None:
                    continue
                m["vol"] = vf.get(ym)
                nx = B.add_months(ym, 1)
                panel_f.setdefault(ym, {})[th["id"]] = m
                fwd_f.setdefault(ym, {})[th["id"]] = (lf[nx][0] / lf[ym][0] - 1) if nx in lf else None
        btf = B.backtest(panel_f, fwd_f, variant, att_w, train + judge)
        rows_f = [(ym, btf["picks"][ym], btf["top"][ym], btf["all"][ym]) for ym in sorted(btf["top"])]
        fo = S.strict_record(rows_f, kind="theme", survivor="free", set_from=B.TEST_FROM,
                             note="fund prices only: a theme counts from its own fund's first full year, signal and returns alike")
        fo["themes_by_month"] = round(sum(len(panel_f.get(k, {})) for k in btf["picks"]) / max(1, len(btf["picks"])), 1)
        rec["strict"] = {"version": S.VERSION, "published": pub, "fund_only": fo, "verdict": fo["verdict"], "words": fo["words"]}
    except Exception as e:  # noqa: BLE001 - the strict test must never stop the daily file
        rec["strict"] = {"error": str(e)[:200]}
    # readership: added on top of the rule, set 2016-07..2020-12, judged 2021 on
    wtrain = [m for m in months if "2016-07" <= m <= B.WIKI_TRAIN_END]
    wjudge = [m for m in months if m > B.WIKI_TRAIN_END]
    wtab = []
    for w in (0.0, 0.25, 0.5):
        b3 = B.backtest(panel, fwd, variant, att_w, wtrain + wjudge, extra=wsurge_by_month(wsurge), extra_w=w)
        wtab.append({"weight": w, "set": B.period_stats(b3, "2016-07", B.WIKI_TRAIN_END), "judged": B.period_stats(b3, "2021-01", "9999")})
    t_base = (wtab[0]["set"].get("t") or 0)
    better = [r for r in wtab[1:] if (r["set"].get("t") or -9) >= t_base + B.READS_MIN_GAIN]
    wbest = max(better, key=lambda r: r["set"].get("t")) if better else wtab[0]
    rec["readership"] = {"table": wtab, "picked_weight": wbest["weight"], "verdict": B.verdict(wbest["judged"]) if wbest["weight"] > 0 else "not added (no help on 2016-2020)"}
    wiki_w = wbest["weight"]
    # fund inflows: monthly share of assets from the issuers' daily creations (history is short)
    fm = flow_monthly(fdocs, cur_month)
    fpanel = {}
    for ym, per in fm.items():
        for tid, v in per.items():
            fpanel.setdefault(ym, {})[tid] = v
    fl = {"spreads": {}, "top": {}, "all": {}}
    for ym in sorted(fpanel):
        rows = {k: v for k, v in fpanel[ym].items() if kinds.get(k) == "theme" and fwd.get(ym, {}).get(k) is not None}
        if len(rows) < 10:
            continue
        sc = B.pct_ranks(rows)
        best = sorted(sc, key=lambda k: -sc[k])[:B.TOP_N]
        f = fwd[ym]
        a_all = sum(f[k] for k in sc) / len(sc)
        a_t = sum(f[k] for k in best) / len(best)
        fl["spreads"][ym], fl["top"][ym], fl["all"][ym] = a_t - a_all, a_t, a_all
    fstat = B.period_stats(fl, "0000", "9999")
    rec["inflows"] = {"months": fstat["months"], "from": fstat.get("from"), "to": fstat.get("to"), "spread_pct": fstat.get("spread_pct"),
                      "t": fstat.get("t"), "hit_pct": fstat.get("hit_pct"),
                      "verdict": "too short to test" if (fstat["months"] or 0) < 60 else B.verdict(fstat),
                      "weight": round(B.FLOW_WEIGHT, 3), "note": "Issuer creation history starts in 2025, so inflows carry a fixed third of the score, untested."}
    # ---- today
    W = B.heat_weights(att_w)
    th_now, th_ago = today_rows(THEMES, members, daily, spx_rows, fdocs, funds, wiki, variant, 0), \
        today_rows(THEMES, members, daily, spx_rows, fdocs, funds, wiki, variant, 21)
    themes_out = rank_today(th_now, th_ago, W, wiki_w, variant)
    # history heat (price and volume only: no inflow history) for every theme, sector and asset
    hist_heat = {}
    for ym in months:
        rows = panel_all.get(ym) or {}
        if len(rows) < 10:
            continue
        sc = B.score_month(rows, variant, att_w)
        for k, v in sc.items():
            hist_heat.setdefault(k, {})[ym] = round(v, 1)
    # ---- ETFs and stocks today
    etf_rows = etf_today(THEMES, daily, spx_rows, fdocs, funds, variant, W, themes_out)
    raw = {}
    stock_out = stocks_today(THEMES, members, daily, spx_rows, stock_rows, variant, W, themes_out, raw)
    bench = bench_row(daily, spx_rows, fdocs, funds, variant)
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    top = [r for r in themes_out if r["kind"] == "theme"][:5]
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": last_day, "source": SOURCE,
           "benchmark": bench, "weights": {k: round(v, 3) for k, v in W.items()}, "readership_weight_in_attention": wiki_w,
           "rule": rec["rule"], "verdict": rec["verdict"], "record": rec,
           "summary": summary_text(top, themes_out, rec, bench),
           "themes": themes_out, "top_etfs": etf_rows[:25], "top_stocks": stock_out[:40],
           "boards": boards(themes_out, etf_rows, stock_out),
           "coverage": {"symbols": len(daily), "of": len(syms), "from_bank": sorted(s for s, h in src.items() if h == "bank"),
                        "missing": sorted(s for s in syms if s not in daily), "fund_files": len(fdocs), "wiki_articles": len(arts),
                        "corporate_actions": {k: d for k, d in ((x, B.corporate_action(daily[x])) for x in sorted(daily) if x not in etf_set and not x.startswith("^")) if d},
                        "behind": {k: v[-1][0] for k, v in sorted(daily.items()) if B.close_on(v, last_day) is None},
                        "notes": {k: v for k, v in list(notes.items())[:80]}},
           "files": {"history": "/" + HIST, "stocks": "/" + STOCKS, "etfs": "/" + ETFS, "lookup": "/" + LOOKUP},
           "method": method_text(variant, att_w, wiki_w)}
    hist = {"engine": ENGINE, "version": VERSION, "as_of": last_day, "generated_at": generated,
            "spx": [[k, round(v, 4)] for k, v in sorted(spx_m.items()) if k >= "1995-01"],
            "themes": {th["id"]: {"name": th["name"], "kind": th["kind"],
                                  "line": [[k, round(v[0], 3), {"fund": 0, "basket": 1, "proxy": 2}.get(v[1], 0)] for k, v in sorted(lines[th["id"]].items()) if k >= "1995-01"],
                                  "heat": [[k, v] for k, v in sorted(hist_heat.get(th["id"], {}).items())],
                                  "vol": [[k, round(v, 3)] for k, v in sorted(vols[th["id"]].items()) if k >= "1995-01"],
                                  "reads": [[k, round(v, 3)] for k, v in sorted(wsurge.get(th["id"], {}).items())],
                                  "fund_from": first_fund_month(lines[th["id"]])}
                       for th in THEMES},
            "record": {"top": [[k, round(v, 5)] for k, v in sorted(bt["top"].items())],
                       "all": [[k, round(v, 5)] for k, v in sorted(bt["all"].items())],
                       "picks": [[k, v] for k, v in sorted(bt["picks"].items())]}}
    lookup = {r["t"]: [r["heat"], r["themes"][0] if r["themes"] else None, r.get("theme_heat"), r.get("state")] for r in stock_out}
    for r in etf_rows:
        lookup.setdefault(r["t"], [r["heat"], r["theme"], r.get("theme_heat"), r.get("state")])
    look = {"engine": ENGINE, "version": VERSION, "as_of": last_day, "columns": ["heat", "theme", "theme_heat", "theme_state"],
            "themes": {r["id"]: [r["name"], r["heat"], r["state"], r["rank"]] for r in themes_out}, "tickers": lookup}
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "as_of": last_day, "rule": rec["rule"], "verdict": rec["verdict"], "set": rec["set"], "judged": rec["judged"],
                "top": [[r["name"], r["heat"]] for r in top], "missing": doc["coverage"]["missing"][:40], "elapsed": doc["elapsed_seconds"]}
    put_json(client, DOC, doc)
    put_json(client, HIST, hist, max_age=3600)
    put_json(client, STOCKS, {"engine": ENGINE, "version": VERSION, "as_of": last_day, "benchmark": bench, "stocks": stock_out}, max_age=1800)
    put_json(client, ETFS, {"engine": ENGINE, "version": VERSION, "as_of": last_day, "benchmark": bench, "etfs": etf_rows}, max_age=1800)
    put_json(client, LOOKUP, look, max_age=1800)
    keep = dict(bank)
    for sym, rows in daily.items():
        if src.get(sym) != "bank":
            keep[sym] = {"at": rows[-1][0], "m": monthly[sym], "d": [list(r) for r in rows[-420:]]}
    client.put_object(Bucket=BUCKET, Key=BANK, Body=gzip.compress(json.dumps(keep, separators=(",", ":")).encode(), 6),
                      ContentType="application/json")
    client.put_object(Bucket=BUCKET, Key=WIKI_BANK, Body=gzip.compress(json.dumps(wiki, separators=(",", ":")).encode(), 6),
                      ContentType="application/json")
    put_json(client, STATE, {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": last_day, "symbols": len(daily),
                             "missing": len(doc["coverage"]["missing"]), "rule": rec["rule"], "verdict": rec["verdict"],
                             "elapsed_seconds": doc["elapsed_seconds"]})
    try:       # winners, losers and the hottest stocks: added after everything the page already had is written
        client.put_object(Bucket=BUCKET, Key=RAW_BANK, Body=gzip.compress(json.dumps({"as_of": last_day, "raw": raw}, separators=(",", ":")).encode(), 6),
                          ContentType="application/json")
        moved = moves_docs(client, daily, spx_rows, stock_rows, raw, stock_out, themes_out, bench, W, variant, att_w)
    except Exception as e:  # noqa: BLE001 - yesterday's two files stand
        moved = {"error": "%s: %s" % (type(e).__name__, str(e)[:200])}
        print("[theme-heat] moves:", moved["error"])
    return {"ok": True, "as_of": last_day, "rule": rec["rule"], "verdict": rec["verdict"], "judged": rec["judged"],
            "top": [[r["name"], r["heat"]] for r in top], "symbols": len(daily), "elapsed_seconds": doc["elapsed_seconds"], "moves": moved}


def moves_alone(client, dry=False):
    """moves.json and hot-stocks.json from the bars, yardstick and heat of the last full run"""
    doc, stock_doc = read_s3(client, DOC), read_s3(client, STOCKS)
    daily = {k: [tuple(r) for r in b.get("d") or []] for k, b in read_s3(client, BANK, gz=True).items()}
    try:
        raw = read_s3(client, RAW_BANK, gz=True)["raw"]
    except Exception:  # noqa: BLE001 - before the first full run of 1.2.0: measured again from the same kept bars
        rows = {r["t"]: r for r in columnar(read_s3(client, STOCKS_IN))}
        raw = {r["t"]: raw_of(r["t"], daily[r["t"]], daily[BENCH["index"]], rows, doc["rule"]["momentum"]) for r in stock_doc["stocks"] if r["t"] in daily}
    stock_rows = {r["t"]: r for r in columnar(read_s3(client, STOCKS_IN))}
    return moves_docs(client, daily, daily[BENCH["index"]], stock_rows, raw, stock_doc["stocks"], doc["themes"], doc["benchmark"],
                      doc["weights"], doc["rule"]["momentum"], doc["rule"]["volume_weight"], dry)


def raw_of(t, rows, spx_rows, stock_rows, variant):
    s = stock_rows.get(t) or stock_rows.get(t.replace("-", ".")) or {}
    cap, lt20 = s.get("cap"), s.get("lt20")
    return {"mom": mom_raw(B.dmeasures(rows, spx_rows), variant), "vol": B.dvol_surge(rows),
            "p20": round(1e4 * lt20 / cap, 2) if (lt20 is not None and cap) else None, "p60": s.get("lt5_bp")}


def mom_raw(mm, variant):
    if variant != "mblend":
        return mm.get(variant)
    xs = [mm.get(k) for k in ("m3", "m6", "m12_1")]
    return sum(xs) / 3 if all(x is not None for x in xs) else None


def moves_docs(client, daily, spx_rows, stock_rows, raw, stock_out, themes_out, bench, W, variant, att_w, dry=False):
    """data/theme-heat/moves.json and hot-stocks.json (th_moves has the rules)"""
    import polygon_bankfirst as P
    t0 = time.time()
    wide = read_s3(client, DIRECTORY)
    listed = {}
    for r in wide["rows"]:
        r = dict(zip(wide["cols"], r))
        if r["kind"] == "stock":
            listed[r["t"]] = r

    def day_of(ms):
        return P._row_date(ms).isoformat()

    def bank(t):
        key = EOD_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in t)[:80] + ".json.gz"
        try:
            return read_s3(client, key, gz=True)
        except Exception:  # noqa: BLE001 - not in the bank
            return None
    # the last session both the page and the bank have
    spy = M.tail_rows(bank("SPY"), day_of)
    if not spy:
        raise RuntimeError("the daily bank has no SPY")
    spx = [r for r in spx_rows if r[0] <= spy[-1][0]]
    at = M.at_days([r[0] for r in spx])
    if spy[-1][0] != at["now"]:
        raise RuntimeError("the bank ends %s, the index %s" % (spy[-1][0], at["now"]))
    month_ago = spx[:-21]
    # who is in what
    with ThreadPoolExecutor(max_workers=8) as pool:
        def line(f):
            try:
                return f, read_s3(client, LINES % f, gz=True)
            except Exception:  # noqa: BLE001
                return f, {}
        lines = dict(pool.map(line, sorted({e for th in THEMES for e in th["etfs"]})))
    members, abroad, belongs = {}, {}, {}
    for th in THEMES:
        members[th["id"]], abroad[th["id"]] = M.theme_members(th, lines, {**{k: {"name": n} for k, n in M.OTC.items()}, **listed})
        for t in members[th["id"]]:
            belongs.setdefault(t, []).append(th["id"])
    etf_set = [M.canon(e) for th in THEMES for e in th["etfs"]]
    big = {t for t, r in listed.items() if (r.get("mcap") or 0) >= M.MIN_CAP and (r.get("adv") or 0) >= M.MIN_DOLLARS}
    names = sorted(set(belongs) | set(etf_set) | big)
    heat0 = {M.canon(r["t"]): r for r in stock_out}
    raw0 = {M.canon(k): v for k, v in raw.items()}
    second = {}
    for k, d in at.items():
        m = {}
        for kind in ("sep", "sfp"):
            try:
                m.update({t: v[3] for t, v in read_s3(client, SECOND % (kind, d[:4], d), gz=True).items() if v and v[3]})
            except Exception:  # noqa: BLE001 - that day is not checked
                pass
        second[k] = m

    # money: true creations for the funds, three labelled readings for a stock
    fund_rows = {f["t"]: f for f in columnar(read_s3(client, FUNDS))}
    fund_names_all = {M.canon(k): f.get("name") for k, f in fund_rows.items()}
    raw_etf = sorted({e for th in THEMES for e in th["etfs"]} | set(BENCH["funds"]))
    with ThreadPoolExecutor(max_workers=16) as pool:
        def fdoc(f):
            try:
                return f, read_s3(client, FUND_DOC % f)
            except Exception:  # noqa: BLE001 - no file for that fund
                return f, None
        fdocs = {k: v for k, v in pool.map(fdoc, raw_etf) if v}
    spx_days = [r[0] for r in spx]
    came = {M.canon(f): fund_money(f, fdocs, fund_rows, spx_days) for f in raw_etf}
    try:
        rt = read_s3(client, RETAIL)
        ix = {c: i for i, c in enumerate(rt.get("row_cols") or [])}
        retail = {M.canon(x[ix["t"]]): (rt.get("state_label") or {}).get(x[ix["state"]], x[ix["state"]]) for x in rt.get("tiles") or [] if x[ix["state"]]}
        retail_day = rt.get("as_of")
    except Exception:  # noqa: BLE001 - shown as missing
        retail, retail_day = {}, None

    def through(t):
        """[1d, 1w, 1m, 1q, 1y] dollars, or Nones: a zero in that file means no holding fund has a reading"""
        for k in (t.replace(".", "-"), t):
            try:
                x = read_s3(client, STOCK_DOC % k)
                return [x["flows_usd"][i] or None for i in (0, 1, 2, 3, 5)]
            except Exception:  # noqa: BLE001 - held by no fund
                continue
        return [None] * 5

    def one(t):
        doc = bank(t)
        rows = M.tail_rows(doc, day_of)
        kept = not rows or rows[-1][0] != at["now"]
        if kept:              # not in the daily bank (an over-the-counter ADR): the bars the engine already has
            old = daily.get(t.replace(".", "-")) or daily.get(t) or []
            rows = M.despike([(d, c, c * (v or 0)) for d, c, v in old[-M.TAIL:] if d <= at["now"]])
        ch = M.changes(rows, at)
        if not ch:
            return t, None
        splits = [d for d, _ in (doc or {}).get("later_splits") or [] if str(d) > at.get("y", "")]
        ch, blank, n, ok = M.settle(ch, M.second_changes(t, second), splits)
        odd = M.odd_step(rows)
        if odd:
            for k in M.KEYS:
                if at.get(k) and at[k] < odd and ch.get(k) is not None and M.second_changes(t, second).get(k) is None:
                    ch[k] = None
                    blank.append(k)
        trio = [(d, c, x / c) for d, c, x in rows]
        r = {"ch": ch, "blank": blank, "n": n, "ok": ok, "close": rows[-1][1], "dollars": sum(x[2] for x in rows[-20:]) / min(20, len(rows))}
        if t not in etf_set:
            r["through"] = M.money(through(t))
            press, r["pshare"] = ([None] * 5, None) if kept else M.pressure(doc, day_of, spx_days)
            r["press"] = M.money(press)
            s = {"t": t}
            s.update(raw0.get(t) or raw_of(t, trio, spx, stock_rows, variant))
            r["raw"] = s if len(rows) > 126 else {}
            r["now"] = {"mom": s.get("mom"), "vol": s.get("vol")}
            old = [x for x in trio if x[0] <= month_ago[-1][0]]
            r["ago"] = {"mom": mom_raw(B.dmeasures(old, month_ago), variant), "vol": B.dvol_surge(old)} if len(old) > 126 else {}
        return t, r
    got = {}
    with ThreadPoolExecutor(max_workers=24) as pool:
        for t, r in pool.map(one, names):
            if r:
                got[t] = r
    if len(got) < 0.7 * len(names):
        raise RuntimeError("only %d of %d names have a close on %s" % (len(got), len(names), at["now"]))
    sticks = {k: M.Yardstick([v.get(k) for v in raw0.values()]) for k in ("mom", "vol", "p20", "p60")}
    pv_now = M.price_part({t: r["now"] for t, r in got.items() if r.get("now", {}).get("mom") is not None}, att_w)
    pv_ago = M.price_part({t: r["ago"] for t, r in got.items() if r.get("ago", {}).get("mom") is not None}, att_w)
    stocks = {}
    for t, r in got.items():
        if "raw" not in r:
            continue
        own = heat0.get(t)
        d = listed.get(t) or {}
        heat, parts = (own["heat"], own["pillars"]) if own else M.heat_of(r["raw"], sticks, W)
        s = stock_rows.get(t) or stock_rows.get(t.replace(".", "-")) or {}
        stocks[t] = {"name": d.get("name") or M.OTC.get(t) or (own or {}).get("name") or s.get("n") or next((members[i][t][0] for i in belongs.get(t, ()) if members[i][t][0]), None),
                     "heat": heat, "parts": parts, "chg": round(pv_now[t] - pv_ago[t], 1) if t in pv_now and t in pv_ago else None,
                     "cap": d.get("mcap") or s.get("cap"), "dollars": r["dollars"], "held": d.get("why") == "pinned", "ch": r["ch"]}
    try:
        book = read_s3(client, HOT_BOOK, gz=True)
    except Exception:  # noqa: BLE001 - the first day
        book = {}
    hot = M.hot_tables(stocks, belongs, themes_out, {})
    book, since = M.runs(book, at["now"], hot["list"])
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    meta = {"engine": ENGINE, "version": VERSION, "as_of": at["now"], "at": {k: at.get(k) for k in M.KEYS}, "generated_at": generated}
    held = [f for f in BENCH["funds"] if came[f]["flow"][2] is not None and came[f]["aum"]]      # Vanguard's share count covers every share class, not the ETF: no reading
    whole = sum(f.get("aum") or 0 for f in fund_rows.values() if f.get("current"))
    cover = [round(100.0 * sum(f.get("aum") or 0 for f in fund_rows.values() if f.get("current") and f.get(k) is not None) / whole) if whole else None for k in ("w1", "w5", "w20", "w60")]
    bch = {"name": "S&P 500", "t": BENCH["fund"], "ch": [M.changes([(d, c, 0) for d, c, _ in spx], at).get(k) for k in M.KEYS],
           "funds": held, "flow": [sum(came[f]["flow"][i] for f in held) if held and all(came[f]["flow"][i] is not None for f in held) else None for i in range(5)],
           "aum": _r0(sum(came[f]["aum"] or 0 for f in held)) if held else None}
    funds = {t: r for t, r in got.items() if t in etf_set}
    compared, agreed = sum(r["n"] for r in got.values()), sum(r["ok"] for r in got.values())
    moves = {**meta, "bench": bch, "columns": ["name", "d", "w", "m", "q", "y", "cap", "close", "blank", "flow", "press", "retail", "press_share"],
             # cap: a stock's market value, a fund's assets. flow: dollars over 1, 5, 20, 60, 252 sessions - a fund's own creations, a stock's share of its funds'
             "rows": {t: [stocks[t]["name"] if t in stocks else fund_names_all.get(t)] + [r["ch"].get(k) for k in M.KEYS] +
                      [_r0(stocks[t]["cap"] if t in stocks else came[t]["aum"]) or None, round(r["close"], 4), "".join(r["blank"]) or None] +
                      ([r["through"], r["press"], retail.get(t), r["pshare"]] if t in stocks else [M.money(came[t]["flow"]), None, retail.get(t), None])
                      for t, r in sorted(got.items()) if t in belongs or t in funds},
             "flow_sessions": [n for _, n in M.FLOW_WINDOWS], "flow_cover": cover, "retail_as_of": retail_day,
             "flow_days": {t: [came[t]["as_of"], came[t]["n"], came[t]["src"]] for t in funds},
             "themes": {th["id"]: {"funds": [M.canon(e) for e in th["etfs"] if M.canon(e) in funds],
                                   "stocks": sorted((t for t in members[th["id"]] if t in got), key=lambda t: -(stocks[t]["cap"] or 0)),
                                   "abroad": abroad[th["id"]]} for th in THEMES},
             "check": {"compared": compared, "agreed": agreed, "left_blank": sum(len(r["blank"]) for r in got.values())}}
    try:
        record = read_s3(client, HOT_RECORD)
    except Exception:  # noqa: BLE001 - not tested yet
        record = None
    shown = sorted(set(hot["list"]) | {t for v in hot["by_theme"].values() for t in v})
    hots = {**meta, "bench": bch, "weights": W, "rule": {"momentum": variant, "volume_weight": att_w}, "min_cap": M.MIN_CAP, "min_dollars": M.MIN_DOLLARS,
            "eligible": hot["eligible"], "hot_from": M.HOT, "columns": ["name", "heat", "chg", "momentum", "attention", "inflows", "d", "w", "m", "q", "y", "cap", "flow", "press", "retail", "themes", "press_share"],
            "flow_sessions": [n for _, n in M.FLOW_WINDOWS], "retail_as_of": retail_day,
            "rows": {t: [stocks[t]["name"], stocks[t]["heat"], stocks[t]["chg"]] + [_r1((stocks[t]["parts"] or {}).get(k)) for k in ("momentum", "attention", "inflows")] +
                     [stocks[t]["ch"].get(k) for k in M.KEYS] + [_r0(stocks[t]["cap"]), got[t]["through"], got[t]["press"], retail.get(t), hot["themes_of"].get(t) or [], got[t]["pshare"]] for t in shown},
            "list": hot["list"], "since": since, "first_day": min(book), "by_theme": hot["by_theme"], "through": hot["through"], "record": record}
    out = {"as_of": at["now"], "names": len(names), "measured": len(got), "themes_stocks": len(belongs), "eligible": hot["eligible"], "compared": compared, "agreed": agreed,
           "funds_with_flow": [sum(1 for t in funds if came[t]["flow"][i] is not None) for i in range(5)], "stocks_with_flow": [sum(1 for t in stocks if got[t]["through"][i] is not None) for i in range(5)],
           "stocks_with_pressure": [sum(1 for t in stocks if got[t]["press"][i] is not None) for i in range(5)], "retail": sum(1 for t in retail if t in stocks or t in funds),
           "blank": moves["check"]["left_blank"], "top": hot["list"][:5], "seconds": round(time.time() - t0, 1)}
    if dry:
        return {**out, "moves": moves, "hot": hots}
    put_json(client, MOVES, moves, max_age=1800)
    put_json(client, HOTS, hots, max_age=1800)
    client.put_object(Bucket=BUCKET, Key=HOT_BOOK, Body=gzip.compress(json.dumps(book, separators=(",", ":")).encode(), 6), ContentType="application/json")
    return out


def wsurge_by_month(wsurge):
    out = {}
    for tid, d in wsurge.items():
        for ym, v in d.items():
            out.setdefault(ym, {})[tid] = v
    return out


def first_fund_month(line):
    for k, v in sorted(line.items()):
        if v[1] == "fund":
            return k
    return None


def flow_monthly(fdocs, cur_month):
    """{ym: {theme: net creations in the month / theme fund assets at the start of the month}} from the issuers' series"""
    out = {}
    for th in THEMES:
        per = {}
        for e in th["etfs"]:
            for r in (fdocs.get(e) or {}).get("series") or []:
                if not (isinstance(r, list) and len(r) >= 4) or r[0][:7] >= cur_month:
                    continue
                ym = r[0][:7]
                p = per.setdefault(ym, {})
                p.setdefault(e, [0.0, None])
                p[e][0] += r[1] or 0
                if p[e][1] is None and r[2] and r[3]:
                    p[e][1] = r[2] * r[3]
        for ym, p in per.items():
            fl = sum(v[0] for v in p.values() if v[1])
            aum = sum(v[1] for v in p.values() if v[1])
            if aum > 0:
                out.setdefault(ym, {})[th["id"]] = fl / aum
    return out


def fund_flows(t, fdocs, funds, spx_days, back=0):
    """A fund's net creations over 5, 20 and 60 sessions up to the last S&P 500 session (or `back` sessions before it). The ETF
    universe's own sums come first; where it has none (its daily file is shorter than the window), the sum over the days the
    file has (at least 5 of 20, 30 of 60). A fund whose creations stopped more than FLOW_FRESH sessions earlier has no reading:
    ETF Global's feed ended on Dec 9, and "the last 20 days" of a series that stopped is not the last 20 days."""
    d = fdocs.get(t) or {}
    f = funds.get(t) or {}
    series = d.get("series")
    end = spx_days[-1 - back]
    dated = [str(r[0])[:10] for r in series or [] if isinstance(r, list) and len(r) >= 2 and str(r[0])[:10] <= end]
    as_of = max(dated + ([str(d.get("as_of") or f.get("as_of") or "")[:10]] if back == 0 else []) or [""])
    s = series_flows([r for r in series or [] if isinstance(r, list) and str(r[0])[:10] <= end])
    aum = (d.get("aum") or f.get("aum")) if back == 0 else (s.get("aum") or d.get("aum") or f.get("aum"))
    late = sum(1 for x in spx_days if as_of < x <= end)
    if late > B.FLOW_FRESH:
        return {"aum": aum or s.get("aum"), "w5": None, "w20": None, "w60": None, "run": None, "days20": 0, "days60": 0, "as_of": as_of or None}
    w5 = d.get("w5", f.get("w5")) if back == 0 else None
    w20 = d.get("w20", f.get("w20")) if back == 0 else None
    w60 = d.get("w60", f.get("w60")) if back == 0 else None
    run_ = d.get("run", f.get("run")) if back == 0 else s.get("run")
    days20, days60 = (20 if w20 is not None else 0), (60 if w60 is not None else 0)
    if w5 is None:
        w5, _ = B.window_flows(series, 5, 3, end)
    if w20 is None:
        w20, days20 = B.window_flows(series, 20, 5, end)
    if w60 is None:
        w60, days60 = B.window_flows(series, 60, 30, end)
    if run_ is None:
        run_ = s.get("run")
    return {"aum": aum or s.get("aum"), "w5": w5, "w20": w20, "w60": w60, "run": run_, "days20": days20, "days60": days60, "as_of": as_of}


def fund_money(t, fdocs, funds, spx_days):
    """A fund's net creations in dollars over 1, 5, 20, 60 and 252 sessions: the page's own readings (fund_flows) with the newest day and the
    year beside them. n: the days each one was summed over (a short file says so); src "fmp": counted from FMP's share counts, no day of its own."""
    base = fund_flows(t, fdocs, funds, spx_days)
    d = fdocs.get(t) or {}
    out = {"aum": base["aum"], "as_of": base["as_of"], "src": d.get("src"), "flow": [None] * 5, "n": [0, 5, base["days20"], base["days60"], 0]}
    if base["as_of"] is None or sum(1 for x in spx_days if base["as_of"] < x) > B.FLOW_FRESH:
        return out
    day1, year, ny = d.get("w1"), d.get("w252"), 252
    series = [r for r in d.get("series") or [] if isinstance(r, list) and len(r) >= 2 and str(r[0])[:10] <= spx_days[-1]]
    if day1 is None and series and str(series[-1][0])[:10] == base["as_of"] and series[-1][1] is not None and B.plausible(series[-1]):
        day1 = series[-1][1]
    if year is None:
        year, ny = B.window_flows(series, 252, 200, spx_days[-1])
    out["flow"] = [day1, base["w5"], base["w20"], base["w60"], year]
    out["n"][0], out["n"][4] = (1 if day1 is not None else 0), (ny if year is not None else 0)
    return out


def cut(rows, back):
    return rows[:-back] if back and len(rows) > back else rows


def today_rows(themes, members, daily, spx_rows, fdocs, funds, wiki, variant, back):
    spx = cut(spx_rows, back)
    end_day = spx[-1][0]
    spx_days = [r[0] for r in spx_rows]
    out = {}
    for th in themes:
        fsyms = [e for e in th["etfs"] if e in daily and len(daily[e]) > 300]
        if not fsyms and th.get("proxy") in daily:
            fsyms = [th["proxy"]]
        line_sym = fsyms[0] if fsyms else None
        per = []
        for e in fsyms:
            rws = [r for r in daily[e] if r[0] <= end_day]
            if len(rws) > 300:
                per.append((B.dmeasures(rws, spx), B.dret(rws, 21, spx), B.dret(rws, 63, spx), B.dret(rws, 252, spx)))
        mm = {k: B.median_of([p[0].get(k) for p in per]) for k in ("m1", "m3", "m6", "m12_1")} if per else {}
        r1m, r3m, r12m = (B.median_of([p[i] for p in per]) for i in (1, 2, 3)) if per else (None, None, None)
        names = [n for n in members[th["id"]]["names"] if n in daily] or [e for e in th["etfs"] if e in daily]
        surges = []
        for n in names:
            v = B.dvol_surge([r for r in daily[n] if r[0] <= end_day])
            if v is not None:
                surges.append(v)
        vs = sorted(surges)[len(surges) // 2] if surges else None
        reads = None
        if th["wiki"]:
            tot = {}
            for a in th["wiki"]:
                for d, v in (wiki.get(a, {}).get("d") or []):
                    if d <= end_day:
                        tot[d] = tot.get(d, 0) + v
            reads = B.wiki_surge_daily(sorted(tot.items()))
        flows = [fund_flows(e, fdocs, funds, spx_days, back) for e in th["etfs"]]
        aum = sum(f["aum"] or 0 for f in flows)
        def share(k):
            ok = [f for f in flows if f.get(k) is not None and f.get("aum")]
            if not ok:
                return None, None
            tot = sum(f[k] for f in ok)
            return tot, B.flow_share(tot, sum(f["aum"] for f in ok))
        w5, p5 = share("w5")
        w20, p20 = share("w20")
        w60, p60 = share("w60")
        out[th["id"]] = {"id": th["id"], "name": th["name"], "kind": th["kind"], "line": line_sym or th.get("proxy"),
                         "mm": mm, "vol": vs, "reads": reads,
                         "aum": aum or None, "w5": w5, "w20": w20, "w60": w60, "p5": p5, "p20": p20, "p60": p60,
                         "r1m": r1m, "r3m": r3m, "r12m": r12m, "names": len(names),
                         "flow_as_of": max([f["as_of"] for f in flows if f.get("w20") is not None] or [""]) or None,
                         "flow_funds": [sum(1 for f in flows if f.get("w20") is not None), len(flows)],
                         "flow_days": min([f["days20"] for f in flows if f.get("w20") is not None] or [0])}
    return out


def mom_pcts(rows, variant):
    if variant == "mblend":
        parts = [B.pct_ranks({k: (r["mm"] or {}).get(x) for k, r in rows.items()}) for x in ("m3", "m6", "m12_1")]
        raw = {}
        for k in rows:
            vs = [p[k] for p in parts if k in p]
            if vs:
                raw[k] = sum(vs) / len(vs)
        return B.pct_ranks(raw)
    return B.pct_ranks({k: (r["mm"] or {}).get(variant) for k, r in rows.items()})


def pillar_scores(rows, variant, W, wiki_w):
    mom = mom_pcts(rows, variant)
    vol = B.pct_ranks({k: r.get("vol") for k, r in rows.items()})
    rds = B.pct_ranks({k: r.get("reads") for k, r in rows.items()})
    f20 = B.pct_ranks({k: r.get("p20") for k, r in rows.items()})
    f60 = B.pct_ranks({k: r.get("p60") for k, r in rows.items()})
    out = {}
    for k in rows:
        att_parts = [(vol.get(k), 1.0 - wiki_w), (rds.get(k), wiki_w if wiki_w > 0 else 0.0)]
        num = sum(v * w for v, w in att_parts if v is not None and w > 0)
        den = sum(w for v, w in att_parts if v is not None and w > 0)
        att = num / den if den else vol.get(k)
        fl = [x for x in (f20.get(k), f60.get(k)) if x is not None]
        inflow = sum(fl) / len(fl) if fl else None
        p = {"momentum": mom.get(k), "attention": att, "inflows": inflow}
        out[k] = {"pillars": {a: (round(b, 1) if b is not None else None) for a, b in p.items()},
                  "heat": B.combine(p, W), "reads_pct": rds.get(k), "volume_pct": vol.get(k)}
    return out


def rank_today(now, ago, W, wiki_w, variant):
    sn = pillar_scores(now, variant, W, wiki_w)
    sa = pillar_scores(ago, variant, W, wiki_w)
    out = []
    for k, r in now.items():
        h = sn[k]["heat"]
        h0 = sa.get(k, {}).get("heat")
        out.append({"id": k, "name": r["name"], "kind": r["kind"], "line": r["line"], "heat": h, "heat_1m_ago": h0,
                    "heat_change": round(h - h0, 1) if (h is not None and h0 is not None) else None,
                    "state": B.state_of(h, h0), "pillars": sn[k]["pillars"],
                    "volume_pct": _r1(sn[k]["volume_pct"]), "reads_pct": _r1(sn[k]["reads_pct"]),
                    "rel": {x: _p(r["mm"].get(x)) for x in ("m1", "m3", "m6", "m12_1")},
                    "ret": {"1m": _p(r["r1m"]), "3m": _p(r["r3m"]), "12m": _p(r["r12m"])},
                    "volume_surge_pct": _p(math.exp(r["vol"]) - 1) if r["vol"] is not None else None,
                    "reads_surge_pct": _p(math.exp(r["reads"]) - 1) if r["reads"] is not None else None,
                    "aum": _r0(r["aum"]), "flows": {"w5": _r0(r["w5"]), "w20": _r0(r["w20"]), "w60": _r0(r["w60"]),
                                                    "p5": r["p5"], "p20": r["p20"], "p60": r["p60"]},
                    "names": r["names"], "flow_days": r.get("flow_days"), "flow_as_of": r.get("flow_as_of"), "flow_funds": r.get("flow_funds")})
    out.sort(key=lambda x: -(x["heat"] if x["heat"] is not None else -1))
    for i, r in enumerate(out):
        r["rank"] = i + 1
    return out


def etf_today(themes, daily, spx_rows, fdocs, funds, variant, W, themes_out):
    tmap = {r["id"]: r for r in themes_out}
    spx_days = [r[0] for r in spx_rows]
    rows = {}
    for th in themes:
        for e in th["etfs"]:
            if e not in daily or e in rows:
                continue
            d = daily[e]
            f = fund_flows(e, fdocs, funds, spx_days)
            meta = funds.get(e) or {}
            rows[e] = {"t": e, "name": meta.get("name") or (fdocs.get(e) or {}).get("name"), "theme": th["id"], "theme_name": th["name"],
                       "kind": th["kind"], "mm": B.dmeasures(d, spx_rows), "vol": B.dvol_surge(d), "reads": None,
                       "aum": f["aum"], "w5": f["w5"], "w20": f["w20"], "w60": f["w60"], "run": f["run"], "days20": f["days20"], "flow_as_of": f["as_of"],
                       "p20": B.flow_share(f["w20"], f["aum"]), "p60": B.flow_share(f["w60"], f["aum"]),
                       "r1m": B.dret(d, 21, spx_rows), "r3m": B.dret(d, 63, spx_rows), "r12m": B.dret(d, 252, spx_rows), "inception": meta.get("inception") or (fdocs.get(e) or {}).get("inception")}
    sc = pillar_scores(rows, variant, W, 0.0)
    out = []
    for k, r in rows.items():
        th = tmap.get(r["theme"]) or {}
        out.append({"t": k, "name": r["name"], "theme": r["theme"], "theme_name": r["theme_name"], "kind": r["kind"],
                    "heat": sc[k]["heat"], "pillars": sc[k]["pillars"], "theme_heat": th.get("heat"), "state": th.get("state"),
                    "rel": {x: _p(r["mm"].get(x)) for x in ("m1", "m3", "m6", "m12_1")},
                    "ret": {"1m": _p(r["r1m"]), "3m": _p(r["r3m"]), "12m": _p(r["r12m"])},
                    "volume_surge_pct": _p(math.exp(r["vol"]) - 1) if r["vol"] is not None else None,
                    "aum": _r0(r["aum"]), "flows": {"w5": _r0(r["w5"]), "w20": _r0(r["w20"]), "w60": _r0(r["w60"]),
                                                    "p20": r["p20"], "p60": r["p60"], "run": r["run"], "days20": r["days20"], "as_of": r["flow_as_of"]}})
    out.sort(key=lambda x: -(x["heat"] if x["heat"] is not None else -1))
    for i, r in enumerate(out):
        r["rank"] = i + 1
    return out


def stocks_today(themes, members, daily, spx_rows, stock_rows, variant, W, themes_out, raw=None):
    tmap = {r["id"]: r for r in themes_out}
    belongs = {}
    wts = {}
    for th in themes:
        for n in members[th["id"]]["names"]:
            belongs.setdefault(n, []).append(th["id"])
            w = members[th["id"]]["weights"].get(n)
            if w:
                wts[(n, th["id"])] = w
    rows = {}
    for n, tids in belongs.items():
        if n not in daily or len(daily[n]) < 300:
            continue
        d = daily[n]
        if B.corporate_action(d):
            continue                # a spin-off or merger payout: the price fell, the holder's money did not
        s = stock_rows.get(n) or stock_rows.get(n.replace("-", ".")) or {}
        cap = s.get("cap")
        lt20 = s.get("lt20")
        rows[n] = {"mm": B.dmeasures(d, spx_rows), "vol": B.dvol_surge(d), "reads": None,
                   "p20": round(1e4 * lt20 / cap, 2) if (lt20 is not None and cap) else None,
                   "p60": s.get("lt5_bp"), "cap": cap, "lt20": lt20, "name": s.get("n"), "sector": s.get("sec"), "industry": s.get("ind"),
                   "r1m": B.dret(d, 21, spx_rows), "r3m": B.dret(d, 63, spx_rows), "r12m": B.dret(d, 252, spx_rows), "close": d[-1][1]}
    sc = pillar_scores(rows, variant, W, 0.0)
    if raw is not None:
        raw.update({k: {"mom": mom_raw(r["mm"], variant), "vol": r["vol"], "p20": r["p20"], "p60": r["p60"]} for k, r in rows.items()})
    out = []
    for k, r in rows.items():
        tids = sorted(belongs[k], key=lambda t: -((tmap.get(t) or {}).get("heat") or 0))
        th = tmap.get(tids[0]) or {}
        out.append({"t": k, "name": r["name"], "sector": r["sector"], "industry": r["industry"], "themes": tids,
                    "theme_heat": th.get("heat"), "state": th.get("state"), "heat": sc[k]["heat"], "pillars": sc[k]["pillars"],
                    "rel": {x: _p(r["mm"].get(x)) for x in ("m1", "m3", "m6", "m12_1")},
                    "ret": {"1m": _p(r["r1m"]), "3m": _p(r["r3m"]), "12m": _p(r["r12m"])},
                    "volume_surge_pct": _p(math.exp(r["vol"]) - 1) if r["vol"] is not None else None,
                    "fund_flow_20d": _r0(r["lt20"]), "fund_flow_20d_bp": r["p20"], "fund_flow_5d_bp": r["p60"], "cap": _r0(r["cap"]),
                    "weight_pct": round(max(wts.get((k, t), 0) for t in tids), 2) or None, "close": round(r["close"], 4)})
    out.sort(key=lambda x: -(x["heat"] if x["heat"] is not None else -1))
    for i, r in enumerate(out):
        r["rank"] = i + 1
    return out


def bench_row(daily, spx_rows, fdocs, funds, variant):
    d = daily.get(BENCH["fund"]) or spx_rows
    fl = [fund_flows(t, fdocs, funds, [r[0] for r in spx_rows]) for t in BENCH["funds"]]
    ok = [f for f in fl if f["w20"] is not None and f["aum"]]
    w20 = sum(f["w20"] for f in ok) if ok else None
    aum = sum(f["aum"] for f in ok) if ok else None
    ok60 = [f for f in fl if f["w60"] is not None and f["aum"]]
    w60 = sum(f["w60"] for f in ok60) if ok60 else None
    return {"id": "spx", "name": "S&P 500", "t": BENCH["fund"], "funds": BENCH["funds"],
            "ret": {"1m": _p(B.dret(spx_rows, 21, spx_rows)), "3m": _p(B.dret(spx_rows, 63, spx_rows)), "12m": _p(B.dret(spx_rows, 252, spx_rows))},
            "volume_surge_pct": _p(math.exp(B.dvol_surge(d)) - 1) if B.dvol_surge(d) is not None else None,
            "flows": {"w20": _r0(w20), "w60": _r0(w60), "p20": B.flow_share(w20, aum), "p60": B.flow_share(w60, aum)},
            "aum": _r0(aum), "close": round(spx_rows[-1][1], 2), "as_of": spx_rows[-1][0]}


def boards(themes_out, etfs, stocks):
    th = [r for r in themes_out if r["kind"] != "sector"]
    def top(rows, key, n=10, rev=True):
        ok = [r for r in rows if _get(r, key) is not None]
        return [r["id"] if "id" in r else r["t"] for r in sorted(ok, key=lambda r: _get(r, key), reverse=rev)[:n]]
    return {"hottest": top(th, "heat"), "heating_up": top(th, "heat_change"), "cooling": top(th, "heat_change", rev=False),
            "inflows": top(th, "flows.p20"), "outflows": top(th, "flows.p20", rev=False), "attention": top(th, "pillars.attention"),
            "momentum": top(th, "pillars.momentum"), "etf_inflows": top(etfs, "flows.w20", 15), "etf_outflows": top(etfs, "flows.w20", 15, rev=False),
            "stocks_hottest": top(stocks, "heat", 20), "stocks_volume": top(stocks, "volume_surge_pct", 20)}


def _get(r, key):
    for p in key.split("."):
        r = r.get(p) if isinstance(r, dict) else None
    return r


def summary_text(top, themes_out, rec, bench):
    if not top:
        return "No theme could be ranked today."
    names = ", ".join("%s (%s)" % (r["name"], r["heat"]) for r in top[:3])
    j = rec["judged"]
    return ("Hottest themes now: %s. Rule (%s momentum, trading volume weight %s) picked on 1996-2010; judged 2011-%s the "
            "hottest five themes beat the average theme by %s%% a month (t %s): %s." %
            (names, rec["rule"]["momentum"], rec["rule"]["volume_weight"], (j.get("to") or "")[:4], j.get("spread_pct"), j.get("t"), rec["verdict"]))


def method_text(variant, att_w, wiki_w):
    names = {"m3": "3-month", "m6": "6-month", "m12_1": "12-month skipping the latest month", "mblend": "the average rank of 3-, 6- and 12-1-month"}
    return [
        "Each theme is a group of US-listed funds plus a fixed basket of its best-known stocks (before the first fund listed, the basket stands in, so its early years carry survivorship).",
        "Momentum = %s return against the S&P 500, ranked across themes." % names.get(variant, variant),
        "Attention = how much more the theme's stocks are traded than usual (dollar volume of the last 21 sessions against the 252 before, median name)%s." %
        ("" if wiki_w <= 0 else ", blended with readers of its Wikipedia articles (last 30 days against the year before, weight %s)" % wiki_w),
        "Inflows = net creations into the theme's funds over the last 20 and 60 sessions as a share of their assets (issuer shares x NAV). A fund whose creations are more than %d sessions behind prices has no reading." % B.FLOW_FRESH,
        "Heat = momentum x %.0f%% + attention x %.0f%% + inflows x 33%%, each ranked 0-100 against every theme." % (100 * (1 - B.FLOW_WEIGHT) * (1 - att_w), 100 * (1 - B.FLOW_WEIGHT) * att_w),
        "The momentum measure and the volume weight were picked on signal months 1996-2010 (best t of the hottest five against the average theme, next month) and judged on 2011 onward; readership was tried on 2016-2020 and judged 2021 on.",
        "Stocks: the same three parts on each stock (inflows = funds' net creations looked through to the stock, as basis points of its market value).",
    ]


def _p(x):
    return None if x is None else round(x * 100, 2)


def _r0(x):
    return None if x is None else round(x)


def _r1(x):
    return None if x is None else round(x, 1)


def lambda_handler(event, context):
    return run(event)
