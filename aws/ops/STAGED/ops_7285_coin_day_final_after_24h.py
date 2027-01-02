#!/usr/bin/env python3
"""ops 7285 - APPLY, safe to run again (it sets one figure): the switch carries "coin_day_final_after_hours": 24.
One small object is written; nothing else in it changes; no function is invoked.

The stand-in (1.8.0) hands a coin's row out only when its file was written a number of hours after the day ended -
20 by default - and reads another figure from the switch. ops 7281 read the bucket's own record (519 readings of a
day's row beside its final row): twenty minutes after midnight a row carries about 0.44 of its final dollars; at 22.7
to 22.9 hours it was the final row on four days and still the provisional one on three (2026-11-24, 11-30, 12-02); at
24.3 hours 94 of 95 were final. FMP finishes a coin's day about a day after it ends, at no fixed hour.

So 20 hours is too short for the coins the FMP price bank keeps (their files are written about 22:45 UTC): on a day
FMP is late, yesterday's unfinished row would be handed out as finished. With 24, a file written at 22:45 hands out
the day before yesterday; the coin bank's files (written 00:20 UTC) hand out the day that ended 24 h 20 min before,
as they do now.

TO GO BACK: take the key out of the switch object (the stand-in then uses its own 20), or run this op's twin with
another figure; nothing is ever deleted (the bucket keeps versions).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7285_coin_day_final_after_24h"
BUCKET, HOURS = "justhodl-dashboard-live", 24


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7285 - the switch: a coin's day counts as finished 24 hours after it ends, %s (APPLY)" % now.isoformat(timespec="seconds"))
        check(MS.VERSION == "1.8.0" and MS.COIN_SETTLE_HOURS == 20.0, "the stand-in is %s, its own figure %s" % (MS.VERSION, MS.COIN_SETTLE_HOURS))
        before = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        r.log("the switch before: massive=%s | except %s | off: %s | coin_day_final_after_hours %s | set_by %s at %s" % (
            before.get("massive"), before.get("except"), sorted(k for k, v in (before.get("modes") or {}).items() if v == "off"), before.get("coin_day_final_after_hours"),
            before.get("set_by"), before.get("set_at")))
        check(before.get("massive") in ("first", "off", "auto"), "the switch is one this op knows")
        if fails:
            r.fail("nothing was written")
            return 1
        if before.get("coin_day_final_after_hours") == HOURS:
            r.ok("the switch already says %d: nothing to write" % HOURS)
            return 0
        doc = dict(before)
        doc["coin_day_final_after_hours"] = HOURS
        doc["coin_day_note"] = {"at": now.isoformat(timespec="seconds"), "by": NAME,
                                "why": "FMP finishes a coin's day about a day after it ends, at no fixed hour (ops 7281): a row is handed out only from a file written 24 h after its day"}
        body = json.dumps(doc, indent=1).encode()
        real_raw = MS._raw
        try:
            MS._raw = lambda key: body if key == MS.SWITCH_KEY else real_raw(key)
            MS._doc_cache.clear()
            got = MS._coin_settle_hours()
        finally:
            MS._raw = real_raw
            MS._doc_cache.clear()
        check(got == float(HOURS), "under the new object the stand-in's figure is %s" % got)
        if fails:
            r.fail("nothing was written")
            return 1
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        after = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(after == doc and {k: v for k, v in after.items() if k not in ("coin_day_final_after_hours", "coin_day_note")} == before,
              "the switch reads back as written: %s hours; nothing else changed (massive=%s, except %s, %d engines off)" % (
                  after.get("coin_day_final_after_hours"), after.get("massive"), after.get("except"), sum(1 for v in (after.get("modes") or {}).values() if v == "off")))
        MS._doc_cache.clear()
        check(MS._coin_settle_hours() == float(HOURS), "read from the bucket, the stand-in's figure is now %s (an engine picks it up within twenty minutes)" % MS._coin_settle_hours())
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
