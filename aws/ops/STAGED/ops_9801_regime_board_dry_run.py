#!/usr/bin/env python3
"""ops 9801 - dry run of justhodl-regime-board on the runner, before its first scheduled run.

Khalid, 2026-12-17 05:34 UTC: rank the best assets, stocks and ETFs for today's rates, inflation, liquidity, risk and
carry regime, by risk, with how much to expect and how long to hold, "run against history before presenting it".

Runs the engine's own code with {"dry": true}: it reads FRED, FMP, Kenneth French's file and the risk engine's private
price bank, fills its own private bank (regime-board-bank/), and reports today's regime, the top rows of every table
and the month-by-month test since 2001. It writes none of the public documents. Prints no key.
"""
from pathlib import Path
import json, sys, time, traceback

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-regime-board" / "source"))
NAME = "ops_9801_regime_board_dry_run"


def main():
    from ops_report import report
    import lambda_function as L
    with report(NAME) as r:
        r.heading("ops 9801 - regime board dry run")
        t0 = time.time()
        try:
            out = L.run({"dry": True})
        except Exception as e:  # noqa: BLE001
            r.warn("run failed: %s %s" % (type(e).__name__, str(e)[:300]))
            r.log(traceback.format_exc()[-3000:])
            return
        r.log("elapsed %.1fs (engine says %s)" % (time.time() - t0, out.get("elapsed")))
        r.section("Today")
        r.log("as of %s, coverage %s" % (out.get("as_of"), json.dumps(out.get("coverage"))))
        for p in out.get("pillars") or []:
            r.log("  %s z=%s  %s" % (p["name"], p["z"], p["words"]))
        r.section("Top rows per table (symbol, hold months, score)")
        for g, rows in (out.get("top") or {}).items():
            r.log("%s: %s" % (g, json.dumps(rows)))
        r.section("Test since 2001")
        for g, x in (out.get("test") or {}).items():
            r.log("%s ic %s" % (g, json.dumps(x.get("ic"))))
            r.log("%s record %s" % (g, json.dumps(x.get("record"))))
            r.log("%s portfolio %s" % (g, json.dumps(x.get("portfolio"))))
        r.section("Notes")
        r.log(json.dumps(out.get("notes"))[:4000])


if __name__ == "__main__":
    main()
