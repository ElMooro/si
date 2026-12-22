#!/usr/bin/env python3
"""ops 14821 - corrected engines that feed the pick lists, run once now instead of waiting for tomorrow: insiders, accumulation,
risk radar, sizes"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def J(fn, key=None):
    return ("justhodl-" + fn, {}, "data/%s.json" % (key or fn))


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14821_lists_run_again") as r:
        r.heading("ops 14821 - corrected lists run again")
        bad, doc = run(r, [[J("insider-radar"), J("accumulation-radar"), J("risk-radar"), J("engine-contribution", "engine-contributions")]], code_after="2026-12-22T03:08:00+00:00")
        d = doc("data/insider-radar.json")
        rows = [x for x in d.get("latest_buys") or [] if isinstance(x, dict)]
        r.log("insider buys: %d; largest %s" % (len(rows), [(x.get("ticker"), x.get("date"), x.get("price"), round((x.get("value") or 0) / 1e6, 1)) for x in sorted(rows, key=lambda x: -(x.get("value") or 0))[:12]]))
        r.log("same purchase listed twice: %d" % (len(rows) - len({json.dumps([x.get(k) for k in ("ticker", "date", "insider", "shares", "price")]) for x in rows})))
        r.log("LOOP %s, LOMA %s" % tuple([(x.get("price"), x.get("value")) for x in rows if x.get("ticker") == t][:2] for t in ("LOOP", "LOMA")))
        if bad:
            r.fail("not finished: %s" % ", ".join(bad))
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
