"""ops 14806 - past calls read from their checked grades, the auction calendars after TreasuryDirect renamed its fields, industry
shares over the whole market, and one bar for every tested tool"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T02:14:39+00:00"


def J(fn, key):
    return ("justhodl-" + fn, {}, "data/%s.json" % key)


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14806_checked_grades") as r:
        r.heading("ops 14806 - checked grades, auction calendars, industry shares, one bar")
        bad, doc = run(r, [
            [("justhodl-outcome-checker", {}, "data/signal-grades/summary.json"), J("pead-detector", "pead-signals"), J("backlog", "backlog"),
             J("forward-orders", "forward-orders"), J("catalyst-calendar", "catalyst-calendar"), J("sovereign-fiscal", "sovereign-fiscal"),
             J("foreign-flows", "foreign-flows"), J("auction-crisis-detector", "auction-crisis"), J("buy-check", "buy-check")],
            [J("engine-leaderboard", "engine-leaderboard"), J("alpha-council", "alpha-council"), J("signal-optimizer", "learned-weights"),
             J("sizing-engine", "sizing"), J("magnitude-distributions", "magnitude-distributions"), J("regime-conditional-trust", "regime-conditional-trust"),
             J("signal-halflife", "signal-halflife"), J("proven-alpha", "proven-alpha"), ("justhodl-backtest-engine", {}, "backtest/summary.json"),
             ("justhodl-reports-builder", {}, "reports/scorecard.json"), J("chokepoint", "chokepoint"), J("stock-buying", "stock-buying")],
            [J("strategy-portfolio", "strategy-portfolio"), J("tool-verdicts", "tool-verdicts"), J("firm-stress", "firm-stress")],
        ], code_after=AFTER)
        b = doc("data/engine-leaderboard.json")
        r.log("leaderboard: %s graded of %s; largest average moves %s" % (b.get("n_graded"), b.get("n_items"), sorted((x.get("avg_move_pct") or 0 for x in b["board"]), key=lambda v: -abs(v))[:6]))
        c = doc("data/alpha-council.json")
        r.log("council: %s; consensus %s" % ([(x["engine"], x["n"], x["win_pct"], (x.get("top_call") or {}).get("symbol")) for x in c["council"]][:12],
                                             [(x["symbol"], x["direction"], x["council_n"]) for x in c["consensus_calls"]][:15]))
        p = doc("data/proven-alpha.json")
        r.log("proven alpha: %s" % p.get("summary"))
        r.log("proven: %s" % [(f["family"], f["hit_primary"], f["avg_excess_bps"]) for f in p["families"] if f["verdict"] == "PROVEN"][:25])
        s = doc("data/sizing.json")
        r.log("sizing, largest and smallest: %s" % [(x["signal_type"], x["kelly_pct"]) for x in (s.get("engine_table") or [])][:6])
        k = doc("backtest/summary.json")
        r.log("backtest total %s, realistic %s" % ((k.get("summary") or {}).get("total_return_pct"), (k.get("realistic_summary") or {}).get("total_return_pct")))
        q = doc("data/pead-signals.json")
        d = [x["metrics"]["post_earnings_drift_pct"] for x in q["all_qualifying"] if x["metrics"].get("post_earnings_drift_pct") is not None]
        r.log("post-earnings drift: %s names, from %s to %s" % (len(d), min(d or [0]), max(d or [0])))
        g = doc("data/chokepoint.json")["capture_gap"]["all_rows"]
        r.log("industry shares over 100%%: %s of %s; Schwab %s" % (sum((x["mcap_share_pct"] or 0) > 100 for x in g), len(g), [x["mcap_share_pct"] for x in g if x["ticker"] == "SCHW"]))
        a = doc("data/auction-crisis.json")
        r.log("auction calendar: %s rows, %s" % (len(a.get("forward_calendar") or []), (a.get("calendar_source") or {}).get("coverage")))
        t = doc("data/treasury-auctions.json")
        r.log("next auction: %s, written %s" % (t.get("next"), t.get("generated")))
        r.log("foreign flows auctions: %s" % str((doc("data/foreign-flows.json").get("auctions") or {}))[:400])
        r.log("catalyst calendar: %s" % doc("data/catalyst-calendar.json").get("by_source"))
        v = doc("data/tool-verdicts.json")
        r.log("proven tools: %s" % [x["id"] for x in v["tools"] if x["verdict"] == "edge"])
        r.log("weak: %s" % [(x["id"], x["record"][-70:]) for x in v["tools"] if x["verdict"] == "weak"])
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
