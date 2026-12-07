#!/usr/bin/env python3
"""ops 7273 - APPLY, THE WAY BACK for ops 7272 (and for a wider off after it): the switch is written as ops 7205 left it -
warehouse first for the whole fleet, the daily report and the symbol directory in auto, NOBODY off. Run only to undo. One small object is
written; nothing is deleted (the bucket keeps versions); no function is invoked.

    data/warm/polygon-full/_switch.json   {"massive": "first", "except": ["justhodl-daily-report-v3", "justhodl-symdir"]}

(ops 7182 is the wider way back: {"massive": "auto"} - Massive first for everyone.)
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7273_massive_off_first_group_way_back"
BUCKET = "justhodl-dashboard-live"
EXCEPT = ["justhodl-daily-report-v3", "justhodl-symdir"]      # the directory stays in auto (ops 7282)


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7273 - the switch back: warehouse first for everyone, nobody off, %s (APPLY)" % now.isoformat(timespec="seconds"))
        try:
            before = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        except Exception as e:                      # noqa: BLE001
            before = {}
            r.log("the switch could not be read: %s" % type(e).__name__)
        r.log("the switch before: massive=%s | except %s | off: %s | set_by %s at %s" % (
            before.get("massive"), before.get("except"), sorted(k for k, v in (before.get("modes") or {}).items() if v == "off"), before.get("set_by"), before.get("set_at")))
        doc = {"massive": "first", "except": EXCEPT, "set_at": now.isoformat(timespec="seconds"), "set_by": NAME,
               "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; "
                          "the engines named in except stay in auto (Massive first, the warehouse on a refusal)",
               "except_added": before.get("except_added"), "undid": {"set_by": before.get("set_by"), "set_at": before.get("set_at")}, "to_go_back": {"massive": "auto"}}
        for carried in ("coin_day_final_after_hours", "coin_day_note"):          # settings of the switch that are not about who asks Massive
            if carried in before:
                doc[carried] = before[carried]
        body = json.dumps(doc, indent=1).encode()
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        after = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        (r.ok if after == doc else r.fail)("the switch object reads back as written: massive=%s, except %s, nobody off" % (after.get("massive"), after.get("except")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
