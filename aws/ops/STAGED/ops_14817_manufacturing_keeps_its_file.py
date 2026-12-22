#!/usr/bin/env python3
"""ops 14817 - the older manufacturing survey engine writes its own file, and the manufacturing page's file is whole again"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
AFTER = "2026-12-22T03:27:48+00:00"


def main():
    from _run_chain import run
    from ops_report import report
    with report("ops_14817_manufacturing_keeps_its_file") as r:
        r.heading("ops 14817 - manufacturing page and the survey engine, one file each")
        bad, doc = run(r, [[("justhodl-manufacturing", {}, "data/manufacturing.json")],
                           [("manufacturing-global-agent", {}, "data/manufacturing-measurements.json")]],
                       code_after=AFTER, deploy_wait=4200, same=("justhodl-manufacturing",))
        m, a = doc("data/manufacturing.json") or {}, doc("data/manufacturing-measurements.json") or {}
        r.log("page file: engine %s, generated %s, headline %s" % (m.get("engine"), m.get("generated_at"), str(m.get("headline"))[:300]))
        r.log("survey file: engine %s, generated %s, surveys %s" % (a.get("engine"), a.get("generated_at"), {k: (v or {}).get("current") for k, v in (a.get("us_manufacturing") or {}).items()}))
        if bad or not m.get("headline") or "us_manufacturing" not in a:
            r.fail("not right yet: %s" % bad)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
