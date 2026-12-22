"""ops 14804 - the indicator list without readings too old for their kind, policy rates from the BIS, world money supply from the
four central banks, GDPNow on a year by date, then the engines that count breadth over the list"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T01:52:21+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14804_old_readings_after_fixes") as r:
        r.heading("ops 14804 - old readings leave the indicator list, policy rates, world money supply")
        bad, doc = run(r, [
            [("justhodl-symbol-feed", {}, "data/symbol-feed.json"), ("justhodl-gap-metrics", {}, "data/global-m2.json"),
             ("justhodl-nowcast-desk", {}, "data/nowcast-desk.json"), ("justhodl-regime-anomaly", {}, "data/regime-anomaly.json"),
             ("justhodl-regime-engine", {}, "data/regime.json"),
             ("justhodl-ecb-detail", {}, "data/ecb-detail.json")],
            [("justhodl-tradingview", {}, "data/tradingview.json")],
            [("justhodl-indicator-bus", {}, "data/indicator-bus.json")],
            [("justhodl-allocator", {}, "data/allocator.json"), ("justhodl-canary-warroom", {}, "data/canary-warroom.json"),
             ("justhodl-regime-conditional-router", {}, "data/regime-conditional-router.json"),
             ("justhodl-domain-barometers", {}, "data/domain-barometers.json")]
        ], code_after=AFTER)
        b = doc("data/indicator-bus.json")
        I = b["indicators"]
        r.log("list: %s readings, %s" % (b["n"], {k: v for k, v in (b.get("aged_out") or {}).items() if k != "newest"}))
        for k in ("GBINTR", "DEINTR", "ITINTR", "JPINTR", "AUINTR", "CAINTR", "UNRATE", "BAA10Y", "USIPYY", "USRSYY", "USUR", "US10Y"):
            r.log("%s %s" % (k, {a: (I.get(k) or {}).get(a) for a in ("v", "asof", "src")}))
        m = doc("data/global-m2.json")
        r.log("world money: %s" % {k: v for k, v in m.items() if not isinstance(v, list)})
        r.log("GDPNow: %s" % {k: v for k, v in (doc("data/nowcast-desk.json").get("gdp_nowcast") or {}).items() if k != "history"})
        s = doc("data/symbol-feed.json")
        r.log("prices list: %s" % {k: v for k, v in s.items() if k != "prices"})
        v = doc("data/tradingview.json")
        r.log("watch vault: %s %s" % (v.get("n_live"), v.get("elapsed_s")))
        r.log("regime anomaly: %s" % str(doc("data/regime-anomaly.json").get("hmm"))[:400])
        for k in ("allocator", "canary-warroom", "regime-conditional-router"):
            d = doc("data/%s.json" % k)
            hit = [str(x)[:500] for kk, x in d.items() if "bus" in kk]
            r.log("%s: %s" % (k, hit))
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
