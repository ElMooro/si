#!/usr/bin/env python3
"""ops 14818 - what the checks before could not run because the release was still going out: the call leaderboard, risk sizes, the
back test of past calls, and Best ideas without August's setups"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T03:56:54+00:00"


def J(fn, key=None):
    return ("justhodl-" + fn, {}, "data/%s.json" % (key or fn))


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14818_leftovers_of_the_release") as r:
        r.heading("ops 14818 - leaderboard, risk sizes, back test, best ideas")
        bad, doc = run(r, [
            [J("engine-leaderboard"), ("justhodl-risk-sizer", {}, "risk/recommendations.json"), ("justhodl-backtest-engine", {}, "backtest/summary.json"), J("best-ideas"),
             ("justhodl-corp-calendar", {}, "data/corp-calendar/payouts.json")],
            [J("top-signals"), J("bottom-signals"), J("liq-indicators"), J("dxy-predict"), J("blackswan-watch")],
        ], code_after=AFTER, deploy_wait=3000, same=("justhodl-engine-leaderboard", "justhodl-risk-sizer"))
        b = doc("data/engine-leaderboard.json")
        r.log("leaderboard: %s graded of %s; largest average moves %s" % (b.get("n_graded"), b.get("n_items"), sorted((x.get("avg_move_pct") or 0 for x in b["board"]), key=lambda v: -abs(v))[:6]))
        k = doc("backtest/summary.json")
        r.log("backtest %s: total %s, realistic %s" % (k.get("generated_at"), (k.get("summary") or {}).get("total_return_pct"), (k.get("realistic_summary") or {}).get("total_return_pct")))
        i = doc("data/best-ideas.json")
        r.log("ideas: %s of %s; scorer from August: %s" % (i.get("n_high_conviction"), i.get("n_total"), (i.get("engine_coverage") or {}).get("asym")))
        r.log("top: %s" % [(x.get("symbol") or x.get("ticker"), x.get("conviction") or x.get("score"), x.get("price")) for x in (i.get("titans") or []) + (i.get("high_conviction") or [])][:14])
        pay = doc("data/corp-calendar/payouts.json")["rows"]
        r.log("payouts kept: %d; %s" % (len(pay), [x for x in pay if x[0] in ("JOF", "PIZ", "ECON")]))
        for e in ("top-signals", "bottom-signals", "liq-indicators", "dxy-predict", "blackswan-watch"):
            r.log("%s: %s" % (e, doc("data/%s.json" % e).get("strip")))
        if (i.get("engine_coverage") or {}).get("asym", {}).get("n"):
            bad.append("best-ideas still counts the August scorer")
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
