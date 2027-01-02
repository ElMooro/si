"""ops 10359 - READ-ONLY.  Yahoo's search lists FTSE Russell indexes under the same code with ".FGI" (FTSE:F4GEM ->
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
    random.seed(10359)
    sample = []
    for ns in byns:
        sample += random.sample(sorted(byns[ns]), min(10, len(byns[ns])))
    with report("ops_10359_code_rule_probe") as r:
        r.kv(namespaces=len(byns), rows_in_rule_namespaces=sum(len(v) for v in byns.values()), sample=len(sample))
        tv = {}
        for m in ("global", "cfd"):
            body = json.dumps({"symbols": {"tickers": sample, "query": {"types": []}}, "columns": ["close"]}).encode()
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % m, data=body, headers={"Content-Type": "application/json"}, timeout=30))
                for x in d.get("data") or []:
                    if x.get("d") and x["d"][0] is not None:
                        tv.setdefault(x["s"], x["d"][0])
            except Exception:  # noqa: BLE001
                pass
        res = {}
        hits = defaultdict(lambda: [0, 0])
        for tid in sample:
            ns, code = tid.split(":", 1)
            res[tid] = []
            for rule in RULES[ns]:
                sym = rule.format(c=code, d=code.replace(".", "-"))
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
                time.sleep(0.5)
            r.log("%-28s %s" % (tid, "; ".join("%s:%d bars last %s tv %s" % (x[0], x[1], x[2], x[3]) for x in res[tid])))
        r.section("rules: ids with 20+ daily bars in a year / tried")
        for (ns, rule), (h, t) in sorted(hits.items()):
            r.log("%-10s %-10s %d / %d" % (ns, rule, h, t))
        A.embed(r, "cr", res)
        r.ok("probe done")


if __name__ == "__main__":
    main()
