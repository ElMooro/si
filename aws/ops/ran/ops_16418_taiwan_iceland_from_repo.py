#!/usr/bin/env python3
"""ops 16418 - Taiwan and Iceland on the world curves, from the repository's own code while its deployment waits in the queue (Khalid
Dec 28 03:06 UTC, Taiwan's yields from a primary source): the central bank's auction list into the ns-taiwan bank, then one run of
justhodl-world-curves.  Same code, same outputs as the engines.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-national-stats/source", "aws/lambdas/justhodl-world-curves/source"):
    sys.path.insert(0, str(ROOT / p))


def engine(name):
    spec = importlib.util.spec_from_file_location("engine_" + name.replace("-", "_"), ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % name))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    bad = []
    with report("ops_16418_taiwan_iceland_from_repo") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        N, F = engine("national-stats"), engine("world-curves")
        pub = next(p for p in N.B.plans() if p["slug"] == "ns-taiwan")
        st = N.one(pub, time.time() + 600, None, True)
        r.log("ns-taiwan: %s" % json.dumps({k: st.get(k) for k in ("series", "fresh", "tables", "tables_failed", "errors", "seconds", "written")}, ensure_ascii=False))
        bank = {x["id"]: x for x in F.get_json(s3, F.NAT % "ns-taiwan")["series"]}
        for i, x in sorted(bank.items()):
            if i.startswith("AUCTION"):
                r.log("%s | %s | %d, %s .. %s" % (i, x["name"], len(x["obs"]), x["obs"][0], x["obs"][-1]))
        # the two sources against each other: the 10-year at auction and the traded market's average of the same month
        m = {d[:7]: v for d, v in bank["EG43M01.20"]["obs"]}
        gap = sorted(abs(v - m[d[:7]]) for d, v in bank["AUCTION.10"]["obs"] if d[:7] in m)
        r.log("10-year, auction against the market's month: %d pairs, middle gap %.3f, nine in ten within %.3f, widest %.3f" % (len(gap), gap[len(gap) // 2], gap[int(len(gap) * 0.9)], gap[-1]))
        if gap[int(len(gap) * 0.9)] > 0.15:
            bad.append("auctions do not follow the market")
        out = F.run({}, datetime.now(timezone.utc), log=lambda *a: r.log(" ".join(map(str, a))[:2500]))
        r.log(json.dumps({k: v for k, v in out.items() if k != "build_notes"}, default=str)[:2500])
        d = F.get_json(s3, F.DOC)
        for x in d["build_notes"]:
            r.log("build: " + x)
        L = {x["id"]: x for x in d["lines"]}
        for i in ("TW3M10Y", "TW2S10S", "CUSTW10", "NUSTW", "IS2S10S", "IS3M10Y", "WINV"):
            x = L.get(i)
            r.log("%s: %s" % (i, None if not x else json.dumps({k: x.get(k) for k in ("n", "v", "date", "freq", "from", "daily_from", "moves", "low", "high", "state", "src", "fx", "legs")}, ensure_ascii=False)))
        for c in d["yields"]:
            for q in c["rows"]:
                r.log("%s %s" % (c["cc"], json.dumps(q)))
        r.log("curves %s" % json.dumps([c for c in d["curves"] if c["cc"] in ("TW", "IS")]))
        tv = {n: F.get_json(s3, F.OFF % ("is-%dy-tv" % n)) for n in (2, 5, 10)}
        for n, t in tv.items():
            own = dict(next((x["obs"] for x in F.get_json(s3, F.LIB)["series"] if x["id"] == "IS%02dY" % n), []))
            r.log("Iceland %dY, central bank against TradingView: %s" % (n, [(o["date"], own.get(o["date"]), o["value"]) for o in t["observations"]]))
        for i in ("TW3M10Y", "CUSTW10", "IS2S10S"):
            if i not in L:
                bad.append("no " + i)
        if len(L) < 159 or bad:
            r.fail("lines %d, %s" % (len(L), bad))
            raise SystemExit(1)
        r.ok("written %s" % d["count"])


if __name__ == "__main__":
    main()
