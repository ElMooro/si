#!/usr/bin/env python3
"""ops 14826 - run the ticker index once and read back the small files the engine data page opens"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14826_ticker_index_files") as r:
        r.heading("ops 14826 - the ticker index and its page files")
        bad, doc = run(r, [[("justhodl-ticker-360", {}, "data/ticker-360/summary.json")]], code_after="2026-12-22T06:36:00+00:00")
        s = doc("data/ticker-360/summary.json")
        r.log("ticker index: %s tickers, %d page files, mean %s" % (s.get("indexed_tickers"), len(s.get("shards") or {}), s.get("mean_reported_domains")))
        for t in ("AAPL", "NVDA", "SPY", "A"):
            d = doc("data/ticker-360/t/%s.json" % (t + "__")[:2]).get("tickers") or {}
            r.log("%s: %s, file holds %d tickers" % (t, "there" if t in d else "MISSING", len(d)))
            if t not in d and t != "SPY":
                bad.append(t)
        if bad:
            r.fail("not finished: %s" % ", ".join(map(str, bad)))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
