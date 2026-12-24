"""is_lines - the readers of what the system already keeps: fund, gold, currency and coin closes, and FRED. The only part of the styles'
shared code that touches a network or a bucket."""
import gzip
import json
import time
import urllib.request

import is_test as T
import is_world as W

BUCKET = "justhodl-dashboard-live"
BANKS = ("risk-engine-bank/v1/%s.json.gz", "asset-performance-bank/v2/%s.json.gz", "sell-rules-bank/v1/%s.json.gz")
FUNDS = ("SPY QQQ IWM EFA EEM EWJ EWG EWU EWC EWA EWZ EWY FXI INDA XLK XLF XLV XLE XLI XLY XLP XLU XLB XLRE XLC SMH TLT IEF TIP LQD EMB GLD SLV USO UNG DBC DBA CPER UUP FXE FXY FXB FXA FXF BTCUSD").split()
OLDER = {"GLD": "GCUSD", "SLV": "SIUSD"}                   # the metal's own price before the fund existed
FIRST = {"BTCUSD": "2015-01-01"}                           # a year of dependable daily prices on several exchanges before it is used
FRED = {"bill": ("DTB3", 1), "aaa": ("DAAA", 1), "aaa_m": ("AAA", 35), "y2": ("DGS2", 1), "ff": ("DFF", 1), "baa": ("BAA10Y", 1), "y10": ("DGS10", 1), "y20": ("DGS20", 1), "y30": ("DGS30", 1), "walcl": ("WALCL", 1), "base": ("BOGMBASE", 40)}


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def fred(sid, key, first="1990-01-01", tries=4):
    url = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s&observation_start=%s" % (sid, key, first)
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-research/1.0"}), timeout=60) as r:
                return [[o["date"], float(o["value"])] for o in json.loads(r.read())["observations"] if o.get("value") not in (None, "", ".")]
        except Exception:  # noqa: BLE001 - the address holds the key: no message
            time.sleep(2 * (k + 1))
    return []


def closes(get, t):
    """the longest of the system's banked daily closes of a fund: [[date, close with dividends, volume or 0]]"""
    best = []
    for p in BANKS:
        rows = [r for r in ((get(p % t) or {}).get("rows") or []) if r and r[1]] if p else []
        if rows and (not best or (rows[-1][0], -int(rows[0][0].replace("-", ""))) > (best[-1][0], -int(best[0][0].replace("-", "")))):
            best = rows
    return best


def load(days, get, key, log, fred_rows=None, extend=None):
    """-> (lines on the market's days, {ticker: Series}, the S&P 500 fund as a Series). extend(t, rows): the live run's newest closes"""
    fr = fred_rows if fred_rows is not None else {n: fred(sid, key) for n, (sid, _) in FRED.items()}
    miss = [n for n in ("bill", "y2", "ff", "baa", "y10", "y30", "walcl") if not fr.get(n)]
    if miss:
        raise RuntimeError("FRED lines missing: %s" % miss)
    on = {n: W.on_days(days, fr.get(n) or [], FRED[n][1]) for n in FRED}
    nan = float("nan")
    pickv = lambda *a: next((x for x in a if x == x), nan)  # noqa: E731
    lines = {"bill": [(x if x == x else 0.0) / 100 for x in on["bill"]], "aaa": [pickv(a, b) for a, b in zip(on["aaa"], on["aaa_m"])], "y2": list(on["y2"]), "ff": list(on["ff"]), "baa": list(on["baa"]), "y10": list(on["y10"])}
    fed, prev = [], None                                   # the Fed's balance sheet since December 2002, the monetary base before it
    for a, b in zip(on["walcl"], on["base"]):
        x, src = (a, "a") if a == a else (b, "b")
        if prev and prev[1] != src:
            k = fed[-1] / x if x else 1.0
        elif not prev:
            k = 1.0
        prev = (x, src)
        fed.append(x * k)
    lines["fed"] = fed
    long20 = {d: v for d, v in fr["y30"]}
    long20.update({d: v for d, v in fr.get("y20") or []})
    older = {"TLT": W.bond(sorted(long20.items()), 20), "IEF": W.bond(fr["y10"], 8.5)}
    assets = {}
    for t in FUNDS:
        rows = closes(get, t)
        if extend:
            rows = extend(t, rows)
        if t in OLDER:
            rows = W.joined([[r[0], r[1]] for r in closes(get, OLDER[t])], rows)
        if t in older:
            rows = W.joined(older[t], rows)
        s = W.fund(t, days, rows, FIRST.get(t)) if rows else None
        if s:
            assets[t] = s
        else:
            log("no closes for %s" % t)
    return lines, assets, assets["SPY"]


def table(w, books, i0):
    """the first look at a test run, one line a style"""
    sp, ief = w.A["SPY"], w.A["IEF"]
    navs = [sp.a[sp.at(i)] for i in range(i0, len(w.days))]
    mix, x = [1.0], 1.0
    for i in range(i0 + 1, len(w.days)):
        a, b = (s.a[s.at(i)] / s.a[s.at(i - 1)] - 1 for s in (sp, ief))
        x *= 1 + 0.6 * a + 0.4 * b
        mix.append(x)
    out = []
    ms = [T.monthly(v, i0, w.months) for v in (navs, mix)]
    bill = {m: w.lines["bill"][w.months[m]] / 12 for m, _ in ms[0]}
    lab = lambda m: w.days[w.months[m]][:7]  # noqa: E731
    wf = T.worst(navs)[0]
    out.append("S&P 500 worst fall %.3f; mix worst %.3f" % (wf, T.worst(mix)[0]))
    for b in books:
        r = [(lab(m), a, s, q, bill[m]) for (m, a), (_, s), (_, q) in zip(T.monthly(b.navs, i0, w.months), *ms)]
        p = [T.part(r, a, z) for a, z in (("0", "9"), ("0", "2010-12"), (T.SPLIT, "9"))]
        f = T.worst(b.navs)[0]
        out.append("%s [%s] worst %.3f | %s" % (b.id, T.verdict(*p, f, wf), f, " | ".join("%s-%s %.1f%% v %.1f%% sh %s v %s t %s vol %.3f" % (q["from"][:4], q["to"][:4], 100 * q["ann"], 100 * q["sp_ann"], q["sharpe"], q["sp_sharpe"], q["t"], q["vol"]) for q in p if q)))
        out.append("    " + json.dumps(T.trades(b, w.days))[:1500])
    return out
