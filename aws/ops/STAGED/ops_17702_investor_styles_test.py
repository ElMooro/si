#!/usr/bin/env python3
"""ops 17702 - the investor styles' record since 1999 on companies as they were: aggregates only in the report, written to data/investor-styles/record.json."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "scripts"), str(ROOT / "aws" / "shared")]


def main():
    from ops_report import report
    import investor_styles_test as V
    with report("ops_17702_investor_styles_test") as r:
        d, w, bs = V.record(r.log)
        for x in V.words(d):
            r.log(x)
        r.log("written %d bytes" % V.publish(d))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("failed", repr(e))
        sys.exit(1)
