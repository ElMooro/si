#!/usr/bin/env python3
"""ops 15602 - justhodl-alts-vs-btc before it goes live (Khalid, 2026-12-22, altvsbtc.com parity). Reads the past year of CoinMarketCap's daily
ranked listings once with the free key already in the system (about 3,600 of this month's 15,000 free credits; writes only the engine's own private
bank alts-vs-btc-bank/v1/), then runs the engine dry and prints its breadth, dominance and gauges beside the site's published figures."""
from pathlib import Path
import json
import os
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-alts-vs-btc/source"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_15602_alts_vs_btc_dry"
SITE_ALTDOM = {"2021-12": .4343, "2025-06": .1090, "2026-11": .1409}
SITE = {"2017-06": (96, None), "2017-12": (None, 519.88), "2019-01": (6, -73.16), "2021-12": (87, 235.1), "2023-08": (14, None), "2024-05": (39, None),
        "2025-12": (13, -63.24), "2026-02": (22, -43.6), "2026-03": (26, -37.6), "2026-04": (27, -37.1), "2026-05": (30, -24.5), "2026-06": (37, -20.6),
        "2026-07": (30, -29.6), "2026-11": (35, -18.84), "2026-12": (49, 0)}


def main():
    from ops_report import report
    import lambda_function as L
    with report(NAME) as r:
        t = time.time()
        if os.environ.get("SKIP_BANK") != "1":
            b = L.run({"bank_only": True, "backfill": 365, "budget": 1500})
            r.log("bank %.0fs %s" % (time.time() - t, json.dumps(b)))
        t = time.time()
        o = L.run({"dry": True, "backfill": 0})
        d, h = o[L.DOC], o[L.ROOT + "history.json"]["s"]
        r.log("dry %.0fs %s" % (time.time() - t, json.dumps(d["coverage"])))
        for k, v in o.items():
            r.log("%s %d bytes" % (k, len(json.dumps(L.clean(v), separators=(",", ":")))))
        r.log(d["read"])
        lib = {s["id"]: dict(s["obs"]) for s in o[L.LIB]["series"]}

        def me(sid, m):
            q = [v for k, v in lib.get(sid, {}).items() if k[:7] == m]
            return q[-1] if q else None
        r.section("breadth against the site (month end: site beat %, ours; site median, ours)")
        for m, (a, b) in SITE.items():
            r.log("%s site %s ours %s | site %s ours %s | t50 %s t250 %s" % (m, a, me("breadth.1y.100", m), b, me("median.1y.100", m), me("breadth.1y.50", m), me("breadth.1y.250", m)))
        r.log("altdom site %s ours %s" % (SITE_ALTDOM, {m: me("altdom", m) for m in SITE_ALTDOM}))
        a, z = L.jget(L.PRIV + "cmc/2025-12.json.gz")["2025-12-22"], L.jget(L.PRIV + "cmc/2026-12.json.gz")["2026-12-21"]
        kd = {x["id"]: x["k"] for x in o[L.ROOT + "board.json"]["rows"]}
        old = {x[0]: x[1] for x in a}
        top = [x for x in z if kd.get(str(x[0])) == "alt"][:100]
        rb = z[0][1] / old[1]
        v = sorted(x[1] / old[x[0]] / rb - 1 for x in top if x[0] in old)
        r.log("one year on CoinMarketCap prices alone (2025-12-22 to 2026-12-21): %d of %d with a price beat, %d of 100, median %.4f; first row id %s" % (sum(1 for x in v if x > 0), len(v), sum(1 for x in v if x > 0), v[len(v) // 2], z[0][0]))
        r.section("today")
        for s in d["breadth"]:
            r.log(json.dumps(s))
        for k, v in d["summary"].items():
            r.log("%s = %s (%s) 30d %s y %s rank %s from %s" % (k, v["v"], v["date"], v["d30"], v["y"], v["rank"], v["from"]))
        r.section("by year end")
        for k in ("others.d", "altdom", "btc.d", "btc.d10", "btc.d100", "btc.d100.es", "btc.d250.es", "stable.d", "usdt.d", "risk", "asm", "ew.btc", "above50"):
            r.log("%s: %s" % (k, " ".join("%s:%s" % (m, me(k, m)) for m in ("2017-12", "2018-12", "2019-12", "2020-12", "2021-06", "2021-12", "2022-12", "2023-12", "2024-12", "2025-06", "2025-12", "2026-06", "2026-11"))))
        r.log("asm parts %s" % json.dumps(d["asm_parts"]))
        r.log("hash buys %s" % d["hash_buys"])
        rows = o[L.ROOT + "board.json"]["rows"]
        for x in rows[:14] + rows[400:403]:
            r.log(json.dumps(x))
        r.log("kinds %s" % {k: sum(1 for x in rows if x["k"] == k) for k in ("btc", "alt", "stable", "copy")})
        r.log("copies %s" % [x["s"] for x in rows if x["k"] == "copy"][:60])
        r.log("top alts %s" % [x["s"] for x in rows if x["k"] == "alt"][:110])


if __name__ == "__main__":
    main()
