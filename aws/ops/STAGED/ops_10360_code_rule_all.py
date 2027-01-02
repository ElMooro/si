"""ops 10360 - READ-ONLY, every row (ops 10359 was a sample), plus the INDEX / CURRENCY candidates Yahoo's search
returned for each row's real name in ops 10354-10356.  ops 10359 notes:   Yahoo's search lists FTSE Russell indexes under the same code with ".FGI" (FTSE:F4GEM ->
F4GEM.FGI) and NYSE / ICE indexes as ^CODE (ICE:ICESEMI -> ^ICESEMI).  For up to 10 blank watchlist ids per exchange
code, try each code-rule spelling on Yahoo (one year of daily bars through the data proxy) and compare with TradingView's
scanner close where it gives one.  Reports which rules give history, so the wiring op can apply them to every row."""
import json
import pathlib
import random
import re
import sys
import time
import urllib.parse
from collections import defaultdict

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
RULES = {"FTSE": ["{c}.FGI", "^{c}"], "ADX": ["{c}.FGI", "{c}.AD"], "CBOEFTSE": ["{c}.FGI", "^{c}"], "ICE": ["^{c}"],
         "NYSE": ["^{c}"], "DJ": ["^{c}", "{c}.DJI"], "HSI": ["^{c}", "{c}.HK", "{d}.HK"], "SGX": ["^{c}", "{c}.SI"],
         "CBOEEU": ["^{c}", "{c}.CBE"], "SIX": ["^{c}", "{c}.SW"], "NASDAQ": ["^{c}"], "CBOE": ["^{c}"], "MSTAR": ["^{c}"],
         "CSEMA": ["^{c}", "{c}.CS"], "DFM": ["{c}.AE", "^{c}"], "EURONEXT": ["^{c}"], "TSX": ["^{c}", "{c}.TO"],
         "OMXBALTIC": ["^{c}"], "ATHEX": ["^{c}", "{c}.AT"], "SPCFD": ["^{c}"], "DJCFD": ["^{c}"], "TSE": ["^{c}", "{c}.T"],
         "BET": ["^{c}"], "JSE": ["^{c}", "{c}.JO"], "MSEI": ["^{c}"], "NSE": ["^{c}", "{c}.NS"]}


def main():
    import importlib.util as iu
    from ops_report import report
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    a = iu.spec_from_file_location("e", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(a)
    a.loader.exec_module(A)
    cen = {}
    for f in ("ops_10348_full_recount_half_1.md", "ops_10349_full_recount_half_2.md"):
        cen.update(P.unpack(ROOT / "aws/ops/reports/latest" / f, "census"))
    byns = defaultdict(list)
    for i, v in cen.items():
        if v[0] in ("quote", "bars") or ":" not in i or any(c in i for c in "/*+()") or i.startswith("1-"):
            continue
        ns = i.split(":")[0]
        if ns in RULES and not re.search(r"\d!$", i):
            byns[ns].append(i)
    sample = sorted(i for v in byns.values() for i in v)
    extra = {}
    for part in (1, 2, 3):
        try:
            rn = P.unpack(ROOT / "aws/ops/reports/latest" / ("ops_10354_real_name_match_part%d.md" % part), "rn")
        except Exception:  # noqa: BLE001
            continue
        for tid, v in rn.items():
            if v.get("type") in ("index", "forex", "bond", "economic") and not re.search(r"(?i)\b(etf|etp|fund|ucits)\b", v.get("name") or ""):
                c = [x[0] for x in v.get("cands") or [] if x[2] in ("INDEX", "CURRENCY")][:2]
                if c:
                    extra[tid] = c
    sample = sorted(set(sample) | set(extra))
    t_start = time.time()
    with report("ops_10360_code_rule_all") as r:
        r.kv(namespaces=len(byns), rows_in_rule_namespaces=sum(len(v) for v in byns.values()), sample=len(sample))
        tv = {}
        for m in ("global", "cfd", "forex", "bonds"):
            for k in range(0, len(sample), 200):
                body = json.dumps({"symbols": {"tickers": sample[k:k + 200], "query": {"types": []}}, "columns": ["close"]}).encode()
                try:
                    d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % m, data=body, headers={"Content-Type": "application/json"}, timeout=30))
                    for x in d.get("data") or []:
                        if x.get("d") and x["d"][0] is not None:
                            tv.setdefault(x["s"], x["d"][0])
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(0.8)
        res = {}
        hits = defaultdict(lambda: [0, 0])
        for tid in sample:
            if time.time() - t_start > 48 * 60:
                r.warn("time cap")
                break
            ns, code = tid.split(":", 1)
            res[tid] = []
            syms = [rule.format(c=code, d=code.replace(".", "-")) for rule in RULES.get(ns, [])]
            syms += [x for x in extra.get(tid, []) if x not in syms]
            for sym in syms:
                rule = sym if tid in extra and sym in extra[tid] else next((ru for ru in RULES.get(ns, []) if ru.format(c=code, d=code.replace(".", "-")) == sym), sym)
                try:
                    d = json.loads(P.http(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode({"symbol": sym, "range": "1y", "interval": "1d", "nowarehouse": "1"}), timeout=40))
                    cl = [b["close"] for b in d.get("bars") or [] if b.get("close") is not None]
                except Exception:  # noqa: BLE001
                    cl = []
                t = tv.get(tid)
                gap = abs(cl[-1] / t - 1) if (cl and t) else None
                res[tid].append([sym, len(cl), cl[-1] if cl else None, t, round(gap, 4) if gap is not None else None])
                hits[(ns, rule)][1] += 1
                if len(cl) >= 20:
                    hits[(ns, rule)][0] += 1
                time.sleep(0.25)
            if any(x[1] for x in res[tid]):
                r.log("%-28s %s" % (tid, "; ".join("%s:%d bars last %s tv %s" % (x[0], x[1], x[2], x[3]) for x in res[tid] if x[1])))
        r.section("rules: ids with 20+ daily bars in a year / tried")
        for (ns, rule), (h, t) in sorted(hits.items()):
            if t < 3 and h == 0:
                continue
            r.log("%-10s %-10s %d / %d" % (ns, rule, h, t))
        full = sum(1 for v in res.values() if any(x[1] >= 20 for x in v))
        one = sum(1 for v in res.values() if not any(x[1] >= 20 for x in v) and any(x[1] for x in v))
        r.kv(rows_tried=len(res), with_history=full, today_only=one, none=len(res) - full - one)
        A.embed(r, "cr", res)
        r.ok("probe done")


if __name__ == "__main__":
    main()
