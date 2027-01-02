"""ops 10353 - READ-ONLY probe for Khalid 2026-12-20 12:45 UTC: "even the paid only a lot of them we can find on free
sources such as yahoo ... you arent reading the ticker right as ok what that ticker is supposed to be in real life".
For a sample of blank watchlist ids in each exchange code: (1) the real instrument name from the system's own
TradingView symbol search (/tv-search on the data proxy, as the site's search uses it); (2) which TradingView scanner
markets give a close for it (to check a free series' values); (3) whether Yahoo's public search answers from the runner."""
import json
import pathlib
import random
import sys
import time
import urllib.parse
from collections import defaultdict

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
MARKETS = ("global", "cfd", "america", "uk", "hongkong", "singapore", "germany", "india", "japan", "china", "economics2",
           "bonds", "futures", "crypto", "coin", "forex", "indices")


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
    blank = [i for i, v in cen.items() if v[0] not in ("quote", "bars") and ":" in i and not any(c in i for c in "/*+()") and not i.startswith("1-")]
    byns = defaultdict(list)
    for i in blank:
        byns[i.split(":")[0]].append(i)
    random.seed(10353)
    sample = []
    for ns in sorted(byns, key=lambda x: -len(byns[x]))[:30]:
        sample += random.sample(byns[ns], min(3, len(byns[ns])))
    with report("ops_10353_real_name_probe") as r:
        r.kv(blank_plain=len(blank), sample=len(sample))
        names = {}
        r.section("1. real names from the system's TradingView search")
        for tid in sample:
            ns, code = tid.split(":", 1)
            try:
                d = json.loads(P.http(P.PROXY + "/tv-search?" + urllib.parse.urlencode({"text": code, "exchange": ns}), timeout=30))
                hit = next((x for x in d.get("symbols") or [] if x.get("symbol", "").upper() == code.upper()), None)
                names[tid] = hit
                r.log("%-34s %s" % (tid, ("%s | %s | %s" % (hit.get("description"), hit.get("type"), hit.get("currency"))) if hit else "no exact hit (%d results)" % len(d.get("symbols") or [])))
            except Exception as e:  # noqa: BLE001
                r.log("%-34s error %s" % (tid, type(e).__name__))
            time.sleep(0.6)
        r.section("2. scanner markets that give a close")
        got = {}
        for m in MARKETS:
            body = json.dumps({"symbols": {"tickers": sample, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
            try:
                d = json.loads(P.http("https://scanner.tradingview.com/%s/scan" % m, data=body, headers={"Content-Type": "application/json"}, timeout=30))
                rows = [x for x in d.get("data") or [] if x.get("d") and x["d"][0] is not None]
                r.log("%-11s %d closes: %s" % (m, len(rows), [x["s"] for x in rows][:12]))
                for x in rows:
                    got.setdefault(x["s"], (m, x["d"]))
            except Exception as e:  # noqa: BLE001
                r.log("%-11s error %s" % (m, type(e).__name__))
            time.sleep(1)
        r.kv(sample_with_scanner_close=len(got))
        r.section("3. Yahoo public search from the runner")
        for q in ("Hang Seng China Enterprises", "FTSE 250"):
            try:
                d = json.loads(P.http("https://query2.finance.yahoo.com/v1/finance/search?" + urllib.parse.urlencode({"q": q, "quotesCount": 5, "newsCount": 0}), timeout=20))
                r.log("%s -> %s" % (q, [(x.get("symbol"), x.get("shortname"), x.get("quoteType")) for x in d.get("quotes") or []]))
            except Exception as e:  # noqa: BLE001
                r.log("%s -> error %s %s" % (q, type(e).__name__, str(e)[:80]))
        A.embed(r, "n53", {"names": names, "scan": got})
        r.ok("probe done")


if __name__ == "__main__":
    main()
