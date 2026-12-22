#!/usr/bin/env python3
"""ops 14824 - insider lists that count a purchase once, options engines that say when they read nothing, and the ticker index's
small page files: run once now and read back"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def J(fn, key=None):
    return ("justhodl-" + fn, {}, key or "data/%s.json" % fn)


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14824_insiders_options_tickers_again") as r:
        r.heading("ops 14824 - insiders, options and the ticker index again")
        bad, doc = run(r, [[J("insider-radar"), J("insider-sell-cluster"), J("options-flow", "flow-data.json"), J("options-gamma"), J("ticker-360", "data/ticker-360/summary.json")],
                           [J("insider-buyback-confluence")]], code_after="2026-12-22T05:50:00+00:00", same=("justhodl-options-flow", "justhodl-options-gamma"))
        d = doc("data/insider-radar.json")
        rows = [x for x in d.get("latest_buys") or [] if isinstance(x, dict)]
        twice = len(rows) - len({json.dumps([x.get(k) for k in ("ticker", "date", "insider", "shares", "price")]) for x in rows})
        r.log("insider buys: version %s, %s in 30 days; same line twice %d; largest %s" % (d.get("version"), d.get("n_buys"), twice, [(x.get("ticker"), x.get("date"), round((x.get("value") or 0) / 1e6, 1)) for x in rows[:14]]))
        r.log("clusters %s" % [(c.get("ticker"), c.get("n_insiders"), round((c.get("total_value") or 0) / 1e6, 1)) for c in (d.get("clusters") or [])[:12]])
        r.log("repeats: %s" % [x for x in d.get("diagnostics") or [] if "repeats" in x])
        g = doc("data/options-gamma.json")
        r.log("options gamma: %s" % json.dumps({k: g.get(k) for k in ("regime", "last_valid_regime", "last_valid_at", "interpretation")}))
        f = doc("flow-data.json")
        r.log("options flow: %s" % json.dumps({k: v for k, v in (f.get("data") or {}).items() if k in ("sentiment", "put_call_ratios", "gamma_exposure", "gamma", "composite")}, default=str)[:900])
        s = doc("data/ticker-360/summary.json")
        r.log("ticker index: %s tickers, %d page files, mean %s" % (s.get("indexed_tickers"), len(s.get("shards") or {}), s.get("mean_reported_domains")))
        if twice:
            bad.append("insider lines listed twice")
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
