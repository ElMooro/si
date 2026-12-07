#!/usr/bin/env python3
"""ops 7282 - APPLY, safe to run again (it adds one name once): the symbol directory is named in the switch's "except",
so it stays in AUTO - Massive first, the warehouse only when Massive refuses - when it gets the stand-in through its
own entry module (source/lists_door.py). One small object is written; nothing else in it changes (the engines running
with Massive off keep their modes and their start time); no function is invoked.

Why not "warehouse first" like the rest of the fleet: the directory reads Massive's list of stocks, and one of its
lanes compares an identifier in Massive's rows with its own spine. The warehouse's stock list carries no identifier
(by rule), so on "first" that comparison would lose its evidence today, while Massive still answers. In auto nothing
changes until the day Massive refuses; that day the switch goes off for everyone and the directory reads the
warehouse's lists (rehearsed: ops 7283).

TO GO BACK: run ops 7273 (it writes the switch as ops 7205 left it, with the directory still excepted), or take the
name out by hand; nothing is ever deleted (the bucket keeps versions).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7282_symbol_directory_stays_auto"
BUCKET, ENGINE = "justhodl-dashboard-live", "justhodl-symdir"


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
        r.heading("7282 - the switch: the symbol directory stays in auto, %s (APPLY)" % now.isoformat(timespec="seconds"))
        before = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        r.log("the switch before: massive=%s | except %s | modes %s | set_by %s at %s" % (
            before.get("massive"), before.get("except"), {k: v for k, v in (before.get("modes") or {}).items()}, before.get("set_by"), before.get("set_at")))
        check(before.get("massive") in ("first", "off") and isinstance(before.get("except"), list) and before.get("only") is None,
              "the switch is one this op knows: a mode for the fleet and a list of engines left in auto")
        check(ENGINE not in (before.get("modes") or {}), "the directory has no mode of its own in the switch")
        if fails:
            r.fail("nothing was written")
            return 1
        if ENGINE in before["except"]:
            r.ok("the directory is already named in except: nothing to write")
            return 0
        doc = dict(before)
        doc["except"] = list(before["except"]) + [ENGINE]
        doc["except_added"] = list(before.get("except_added") or []) + [{
            "engine": ENGINE, "at": now.isoformat(timespec="seconds"), "by": NAME,
            "why": "its stock list is compared with an identifier the warehouse's list does not carry: auto until Massive ends"}]
        body = json.dumps(doc, indent=1).encode()

        real_raw, saved = MS._raw, os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
        decided, was = {}, {}
        try:
            for label, raw in (("before", json.dumps(before).encode()), ("after", body)):
                MS._raw = lambda key, raw=raw: raw if key == MS.SWITCH_KEY else real_raw(key)
                for fn in [ENGINE, "justhodl-daily-report-v3", "justhodl-crypto-ma200", "justhodl-corporate-actions", "justhodl-risk-regime", "justhodl-leaders", "justhodl-bottom"]:
                    os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
                    MS._switch["at"] = 0
                    (was if label == "before" else decided)[fn] = MS.mode()
        finally:
            MS._raw = real_raw
            MS._switch["at"] = 0
            if saved is None:
                os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
            else:
                os.environ["AWS_LAMBDA_FUNCTION_NAME"] = saved
        r.log("the stand-in decides - before: %s" % json.dumps(was))
        r.log("the stand-in decides - after:  %s" % json.dumps(decided))
        check(decided[ENGINE] == "auto" and all(decided[fn] == was[fn] for fn in decided if fn != ENGINE), "the directory is in auto; no other engine's mode changes")
        if fails:
            r.fail("nothing was written")
            return 1
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        after = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(after == doc and after.get("set_at") == before.get("set_at") and after.get("modes") == before.get("modes"),
              "the switch reads back as written: except %s; the off group and its start time unchanged" % after.get("except"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
