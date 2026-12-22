"""ops 14805 - the proven paper book worked out again with every call on its own side, the re-graders, and the lists that had
been reading a file from August"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T02:38:30+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14805_calls_on_their_side") as r:
        r.heading("ops 14805 - every call on its own side, no picks from stopped files")
        bad, doc = run(r, [
            [("justhodl-proven-portfolio", {}, "data/proven-portfolio.json"), ("justhodl-engine-leaderboard", {}, "data/engine-leaderboard.json"),
             ("justhodl-backtest-harness", {}, "data/backtest-harness.json"), ("justhodl-best-ideas", {}, "data/best-ideas.json"),
             ("justhodl-master-ranker", {}, "data/master-ranker.json"), ("justhodl-risk-sizer", {}, "risk/recommendations.json")]
        ], code_after=AFTER)
        p = doc("data/proven-portfolio.json")
        r.log("paper book: %s %s" % (p.get("nav"), p.get("sides")))
        r.log("correction: %s" % p.get("correction"))
        r.log("book: %s" % [(b["ticker"], b["signal_type"], b["direction"], b["weight_pct"]) for b in p.get("book") or []][:45])
        b = doc("data/best-ideas.json")
        r.log("ideas: %s of %s; scorer from August: %s" % (b.get("n_high_conviction"), b.get("n_total"), (b.get("engine_coverage") or {}).get("asym")))
        r.log("top: %s" % [(x.get("symbol"), x.get("conviction_score"), x.get("price")) for x in (b.get("stack") or [])[:12]])
        h = doc("data/backtest-harness.json")
        r.log("live calls re-graded: %s" % str(h.get("live_signal_types"))[:1500])
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
