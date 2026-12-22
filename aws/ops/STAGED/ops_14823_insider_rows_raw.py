#!/usr/bin/env python3
"""ops 14823 - why the insider list holds the same purchase two or three times: the banked Form 4 rows of four public filings, field by field. Read-only."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME = "ops_14823_insider_rows_raw"


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 14823 - the same purchase listed again")
        import fmp_bank as bank
        today = datetime.now(timezone.utc).date()
        per = {}
        for i in range(30):
            day = (today - timedelta(days=i)).isoformat()
            try:
                page = bank.walker("insider-trading-latest", day=day)
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (day, str(e)[:100]))
                continue
            if not isinstance(page, list):
                continue
            whole = Counter(json.dumps(x, sort_keys=True) for x in page)
            per[day] = (len(page), sum(v - 1 for v in whole.values()))
            for x in page:
                if x.get("symbol") in ("KYMR", "DAL", "NNI") and str(x.get("transactionType")).startswith("P"):
                    r.log("%s %s" % (day, json.dumps(x)[:620]))
        r.log("rows and exact repeats by banked day: %s" % json.dumps(per))
    return 0


if __name__ == "__main__":
    sys.exit(main())
