#!/usr/bin/env python3
"""ops 15603 - justhodl-crypto-venues run dry on the runner (Khalid, 2026-12-22, altvsbtc.com parity): totals, venues, sample coins. Writes nothing."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-crypto-venues/source"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_15603_crypto_venues_dry"


def main():
    from ops_report import report
    import lambda_function as L
    with report(NAME) as r:
        o = L.run({"dry": True})
        d = o[L.DOC]
        r.log("%.0fs coins %d totals %s errors %s liq day %s binance day %s" % (d["seconds"], len(d["coins"]), d["totals"], d["errors"], d["liq_day"], d["binance_futures_day"]))
        for v in d["venues"]:
            r.log(json.dumps(v))
        for c in d["coins"][:12]:
            r.log(json.dumps(dict(c, m=c["m"][:10])))
        h = o[L.HIST]
        r.log("liq days %d %s .. %s" % (len(h["liq"]), h["liq"][:2], h["liq"][-3:]))
        r.log("series %d %s" % (len(o[L.LIB]["series"]), [s["id"] for s in o[L.LIB]["series"]][:14]))
        g = sorted((c for c in d["coins"] if c["gap"] and c["r"] and c["r"] < 300), key=lambda c: -c["gap"])[:8]
        r.log("widest gaps %s" % [(c["s"], c["gap"]) for c in g])
        r.log("not covered in top 100: %s" % [c for c in range(1, 101) if c not in {x["r"] for x in d["coins"]}])
        for k, v in o.items():
            r.log("%s %d bytes" % (k, len(json.dumps(v, separators=(",", ":")))))


if __name__ == "__main__":
    main()
