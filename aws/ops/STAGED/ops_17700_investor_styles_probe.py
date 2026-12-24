#!/usr/bin/env python3
"""ops 17700 - read-only: what the banks hold for the investor styles engine (Khalid Dec 24 19:03 UTC: "build an engine that would
pick stocks and etfs and different assets classes and allocations based on different famous investors style"). Prints counts, dates and
the names of fields; no licensed figure. Writes nothing."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import collections
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48))

    def obj(k):
        try:
            b = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as ex:  # noqa: BLE001
            return {"_err": str(ex)[:120]}

    def keys(p):
        out = []
        for pg in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p):
            out += [(o["Key"], o["Size"]) for o in pg.get("Contents") or []]
        return out
    with report("ops_17700_investor_styles_probe") as r:
        for p in ("risk-engine-bank/v1/", "asset-performance-bank/v2/", "sell-rules-bank/v1/"):
            ks = keys(p)
            r.log("%s: %d files, %.1f MB" % (p, len(ks), sum(x[1] for x in ks) / 1e6))
            want = ks if len(ks) < 400 else [k for k in ks if not k[0].split("/")[-1].split(".json")[0].isalpha() or k[0].split("/")[-1].split(".")[0] in
                                             "SPY QQQ IWM EFA EEM TLT IEF SHY BIL TIP LQD HYG GLD SLV DBC USO DBA UNG CPER VNQ UUP FXE FXY FXB FXA FXF XLK XLF XLE XLV XLI XLY XLP XLU XLB XLRE XLC SMH EWJ EWG EWZ FXI EWY INDA EWU EWC EWA AGG EMB BTCUSD ETHUSD".split()]
            with ThreadPoolExecutor(24) as ex:
                for (k, n), d in zip(want, ex.map(lambda x: obj(x[0]), want)):
                    rows = d.get("rows") if isinstance(d, dict) else None
                    if rows:
                        r.log("  %s %s..%s n=%d keys=%s row=%s" % (k.split("/")[-1], rows[0][0], rows[-1][0], len(rows), [x for x in d if x != "rows"][:8], len(rows[-1])))
                    else:
                        r.log("  %s %s" % (k.split("/")[-1], list(d)[:10] if isinstance(d, dict) else type(d).__name__))
        # Sharadar
        for k in ("sep", "sfp", "mcap"):
            d = obj("sharadar-bank/m/%s.json.gz" % k)
            t = d.get("t") or {}
            r.log("sharadar m/%s: %d names, as of %s, fields %s" % (k, len(t), d.get("as_of"), d.get("fields")))
            if k == "mcap":
                by = collections.Counter(m for x in t.values() for m in x)
                r.log("  names by month: " + " ".join("%s=%d" % (m, by[m]) for m in sorted(by) if m.endswith("-06") or m.endswith("-12")))
                ever = set()
                for m in by:
                    top = sorted(((x[m][1], n) for n, x in t.items() if m in x and x[m][1]), reverse=True)[:1500]
                    ever |= {n for _, n in top}
                    if m.endswith("-12"):
                        r.log("  %s size of the 1500th against the 1st: %.5f" % (m, top[-1][0] / top[0][0]))
                r.log("  ever among the 1500 largest: %d" % len(ever))
        for k in ("sep", "sfp"):
            ks = keys("sharadar-bank/%s/d/2026/" % k)
            r.log("sharadar %s 2026: %d files, mean %.0f KB, last %s" % (k, len(ks), sum(x[1] for x in ks) / 1e3 / max(1, len(ks)), ks[-1][0] if ks else None))
            ks = keys("sharadar-bank/%s/d/2003/" % k)
            r.log("sharadar %s 2003: %d files, mean %.0f KB" % (k, len(ks), sum(x[1] for x in ks) / 1e3 / max(1, len(ks))))
        d = obj("sharadar-bank/sf1/t/AAPL.json.gz")
        for ax in ("quarters", "years"):
            x = d.get(ax) or {}
            r.log("SF1 AAPL %s: %d from %s to %s; fields %s" % (ax, len(x), min(x or ["-"]), max(x or ["-"]), list((x or {}).get(max(x or ["-"]), {}))))
        ti = obj("sharadar-bank/tickers.json.gz")
        c = {n: i for i, n in enumerate(ti.get("columns") or [])}
        cat = collections.Counter(x[c["category"]] for x in ti.get("rows") or [] if x[c["table"]] == "SEP")
        r.log("SEP categories %s" % cat.most_common(14))
        r.log("sectors %s" % collections.Counter(x[c["sector"]] for x in ti.get("rows") or [] if x[c["table"]] == "SEP").most_common(14))
        r.log("industries %d" % len({x[c["industry"]] for x in ti.get("rows") or [] if x[c["table"]] == "SEP"}))
        # public side
        f = obj("data/warm/fundamentals-history/t/AAPL.json.gz")
        r.log("SEC history AAPL keys %s; years %s..%s; quarters %d; first quarter row %s" % (list(f), f["years"][0], f["years"][-1], len(f["quarters"]), f["quarters"][-1]))
        for ln in ("revenue", "eps_diluted", "equity", "property_plant_equipment", "total_debt", "shares_diluted", "shares_outstanding"):
            it = f["items"].get(ln) or {}
            r.log("  %s: %s | y %s | q %s" % (ln, list(it), (it.get("y") or [])[-2:], (it.get("q") or [])[-2:]))
        ix = obj("data/fundamentals-history.json")
        r.log("SEC index keys %s; rows %d; row %s" % (list(ix), len(ix.get("rows") or []), json.dumps((ix.get("rows") or [None])[0])[:400]))
        st = time.time()
        ks = keys("data/warm/fundamentals-history/t/")
        r.log("SEC history files %d, %.0f MB, list %.1f s" % (len(ks), sum(x[1] for x in ks) / 1e6, time.time() - st))
        e = obj("data/warm/polygon-full/eod/AAPL.json.gz")
        r.log("EOD AAPL %s n=%s %s..%s later_splits %s" % (list(e), e.get("n"), e.get("first"), e.get("last"), e.get("later_splits")))
        m = obj("data/warm/polygon-full/eod/manifest.json")
        r.log("EOD manifest %s" % json.dumps({k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in m.items()})[:900])
        fb = obj("data/warm/factor-book/matrix/index.json.gz")
        r.log("factor book %s" % json.dumps({k: (v if not isinstance(v, (list, dict)) else (len(v), (list(v)[:3]))) for k, v in fb.items()})[:2500])
        fo = obj("data/institutions/followed.json")
        r.log("followed %s" % json.dumps({k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in fo.items()})[:900])
        ms = fo.get("managers") or fo.get("rows") or []
        r.log("manager row %s" % json.dumps((ms if isinstance(ms, list) else list(ms.values()))[0])[:1500])
        r.log("managers: " + ", ".join(str(x.get("name") or x.get("n") or x.get("manager")) for x in (ms if isinstance(ms, list) else ms.values())))
        for k in ("data/market-events.json", "data/regime-board.json", "data/proven-tools.json", "data/tool-verdicts.json", "data/portfolio-engine.json", "data/sell-signals.json", "data/who-buys.json", "data/campaign-scan.json", "data/pick-models.json", "data/best-trades.json", "data/live-scorecard.json"):
            d = obj(k)
            r.log("%s %s" % (k, json.dumps({a: (b if not isinstance(b, (list, dict)) else (type(b).__name__, len(b))) for a, b in d.items()})[:700]))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("failed", repr(e))
        sys.exit(1)
