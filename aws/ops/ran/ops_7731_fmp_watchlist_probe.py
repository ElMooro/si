"""ops 7731 - READ-ONLY probe: how many blank watchlist ids can FMP (already paid) and free sources fill?

Khalid 2026-12-13 20:47 UTC "Yes, do it" (wire FMP into the watchlist, add free Cboe, FINRA short volume and breadth);
20:50 UTC: wire any free source that fills a gap.  Before building, this op measures coverage on the 7,565 blank ids
from the ops 7641 census (aws/ops/STAGED/ops_7731_blank_ids.json):
  1. fmp_lane.candidates() for every id, FMP batch-quote over all candidates -> ids FMP carries, by exchange;
  2. FMP daily history length for a sample of covered ids;
  3. Cboe public chart history for a few CBOE / Cboe Europe ids, FINRA daily short volume file, Coin Metrics community API.
Writes nothing.  The FMP key is read from justhodl-confluence-meta's environment and never printed.
"""
from pathlib import Path
import collections
import json
import os
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-symdir" / "source"))


def fetch(url, n=400):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)"})
        with urllib.request.urlopen(req, timeout=30) as h:
            raw = h.read()
            return h.status, len(raw), raw[:n].decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return "ERR", 0, ("%s %s" % (type(e).__name__, e))[:200]


def main():
    from ops_report import report
    import boto3
    with report("ops_7731_fmp_watchlist_probe") as r:
        env = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-confluence-meta")["Environment"]["Variables"]
        os.environ["FMP_KEY"] = env.get("FMP_KEY") or env.get("FMP_API_KEY") or ""
        r.kv(fmp_key_present=bool(os.environ["FMP_KEY"]))
        if not os.environ["FMP_KEY"]:
            r.fail("no FMP key in justhodl-confluence-meta; the probe cannot run")
            sys.exit(1)
        import fmp_lane
        ids = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7731_blank_ids.json").read_text())
        cands = {i: fmp_lane.candidates(i) for i in ids}
        appl = {i: c for i, c in cands.items() if c}
        r.kv(blank=len(ids), lane_applies=len(appl))
        uniq = sorted({s for c in appl.values() for s in c})
        r.kv(unique_fmp_symbols=len(uniq))
        q = fmp_lane.batch_quote(uniq)
        r.kv(fmp_knows=len(q))
        covered = {}
        for i, c in appl.items():
            for s in c:
                if s.upper() in q:
                    covered[i] = s
                    break
        byex = collections.Counter(i.split(":")[0] for i in covered)
        tot = collections.Counter(i.split(":")[0] for i in appl)
        r.section("FMP coverage by exchange (covered / lane applies)")
        for ex, n in tot.most_common():
            r.log("%-12s %4d / %4d   e.g. %s" % (ex, byex.get(ex, 0), n, [(k, covered[k]) for k in list(covered) if k.startswith(ex + ":")][:4]))
        r.kv(covered=len(covered))
        r.section("not covered samples")
        miss = [(i, appl[i]) for i in appl if i not in covered]
        for row in miss[:80]:
            r.log(str(row))
        r.section("history sample")
        sample = list(covered.items())[::max(1, len(covered) // 30)][:30]
        lens = []
        for i, s in sample:
            try:
                h = fmp_lane.history(s)
                lens.append(len(h))
                r.log("%s -> %s : %d bars, %s .. %s" % (i, s, len(h), h[0][0] if h else None, h[-1][0] if h else None))
            except Exception as e:  # noqa: BLE001
                r.log("%s -> %s : %s" % (i, s, e))
        r.kv(history_ok=sum(1 for x in lens if x >= 8), history_tried=len(sample))
        Path("/tmp/ops_7731_covered.json").write_text(json.dumps(covered))
        r.section("Cboe public chart history")
        for s in ["BXM", "BXN", "AMT1S", "VIX3M", "SKEW", "BAT20N", "BNL25N", "BDE40N", "IBHY"]:
            st, n, head = fetch("https://cdn.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % s, 160)
            st2, n2, head2 = fetch("https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/_%s.json" % s, 160)
            r.log("%s cdn:%s %d | cdn-api:%s %d %s" % (s, st, n, st2, n2, head2[:120]))
        r.section("FINRA daily short volume")
        for d in ["20261211", "20261212"]:
            st, n, head = fetch("https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt" % d, 300)
            r.log("%s %s %d %s" % (d, st, n, head[:250].replace("\n", " | ")))
        r.section("Coin Metrics community")
        st, n, head = fetch("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?assets=btc&metrics=AdrActCnt,TxCnt,SplyCur,CapMrktCurUSD,CapMVRVCur&page_size=3", 600)
        r.log("%s %d %s" % (st, n, head))
        st, n, head = fetch("https://community-api.coinmetrics.io/v4/catalog/asset-metrics?assets=btc", 300)
        r.log("catalog %s %d %s" % (st, n, head[:200]))
        r.ok("probe done")
    sys.exit(0)


if __name__ == "__main__":
    main()
