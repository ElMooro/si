"""ops 14801 - the first run of the corrected pickers, in the order they read each other: asset picker, opportunity finder and
risk engine, then the risk meter, then the sell rules with their whole test. Prints the readings that were wrong before."""
from pathlib import Path
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T00:56:57+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14801_pickers_after_currency_fix") as r:
        r.heading("ops 14801 - corrected pickers, first run")
        bad, doc = run(r, [
            [("justhodl-asset-picker", {}, "data/asset-picker.json"), ("justhodl-opportunity-finder", {}, "data/opportunity-finder.json"),
             ("justhodl-risk-engine", {}, "data/risk-engine.json")],
            [("justhodl-risk-reward", {}, "data/risk-reward.json")],
            [("justhodl-sell-rules", {"full": True}, "data/sell-signals.json")]], code_after=AFTER)
        f = doc("data/opportunity-finder.json")
        for m in f["methods"]:
            r.log("finder %s passed %s edge %s / %s t %s / %s now %d" % (m["id"], m["record"]["passed"], m["record"]["edge_in"], m["record"]["edge_out"], m["record"].get("t_in"), m["record"].get("t_out"), len(m["now"])))
        r.log("finder currencies: %s" % [(x["s"], x["px"], x["proven"]) for x in f["rows"] if x["k"] == "fx"])
        s = doc("data/sell-signals.json")
        r.log("sell rows %d, can_sell %s, worked %s" % (len(s["rows"]), s.get("can_sell"), s.get("worked")))
        r.log("sell verdicts: %s" % {v: sum(1 for x in s["rows"] if x["v"] == v) for v in ("Sell", "Watch", "Hold")})
        r.log("sell checks: %s" % [(x["t"], x["cls"], x["px"], x["v"], x.get("fire")) for x in s["rows"] if x["t"] in ("SPY", "GLD", "INR", "NOK", "CLUSD", "EURUSD", "USDJPY", "USDCHF", "FXY", "FXF", "BTCUSD", "GCUSD") or x["t"].startswith("FX:")])
        a = doc("data/asset-picker.json")
        r.log("picker ideas: %s" % [(x["sym"], x["exp_12m"], x["p10"], x["p90"]) for x in (a.get("ideas") or [])[:12]])
        x = doc("data/risk-reward.json")
        r.log("risk meter keys: %s" % list(x)[:30])
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
