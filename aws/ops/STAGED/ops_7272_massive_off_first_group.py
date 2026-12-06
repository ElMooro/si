#!/usr/bin/env python3
"""ops 7272 - APPLY, ONCE: Massive is switched OFF for a first group of eight engines. One small object is written;
nothing else changes; no function is invoked. NEVER re-run as a check: ops 7139 and ops 7274 read the result.

Khalid, 2026-12-06: "Ok now keep finishing the massive stuff so we can cancel it".

    data/warm/polygon-full/_switch.json   {"massive": "first", "except": [...], "modes": {<engine>: "off", ...}}

"off" (stand-in 1.8.0, fleet deploy of 2026-12-06 23:0x UTC): the engine's Massive requests are answered by the
warehouse ALONE. What the warehouse does not hold is refused inside the engine - HTTP 403 as a closed account
answers, HTTP 404 for the bars of one name nobody keeps - and each kind refused is logged once
("[massive-standin] Massive is off: nothing held for <kind> - refused here"). Massive is not asked at all.

The first group is the eight engines that still sent requests on to Massive while on "warehouse first"
(ops 7139 section 3b, ops 7269) - the only ones for which off is not the same as first:
  breadth-thrust, ma200-reclaim, supply-chain-graph   asked the year's holidays again at every run: answered now
  crypto-ma200         yesterday's coin day file (Massive's own reaches the bank about 11 h into the next day):
                       refused, the engine reads through the day before
  corporate-actions, deal-scanner, factor-risk, liquidity-profile
                       bars of names the price bank does not keep (about 520 small names, 0.14% of dollars traded):
                       refused as not found, the engine goes on without them
Everyone else stays exactly as ops 7205 left them: warehouse first; justhodl-daily-report-v3 in auto.

The first lines are the dry-run view; the write follows only when every check passes.
TO GO BACK: ops 7273 writes the object as ops 7205 left it (nothing is ever deleted; the bucket keeps versions).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7272_massive_off_first_group"
BUCKET = "justhodl-dashboard-live"
DEPLOYED_AFTER = datetime(2026, 12, 6, 22, 59, tzinfo=timezone.utc)      # fleet deploy #9 (stand-in 1.8.0 knows "modes" and says what off withheld)
EXCEPT = ["justhodl-daily-report-v3"]
GROUP = ["justhodl-breadth-thrust", "justhodl-ma200-reclaim", "justhodl-supply-chain-graph", "justhodl-crypto-ma200",
         "justhodl-corporate-actions", "justhodl-deal-scanner", "justhodl-factor-risk", "justhodl-liquidity-profile"]
OTHERS = ["justhodl-risk-regime", "justhodl-bottom", "justhodl-katlin", "justhodl-market-internals", "justhodl-leaders", "justhodl-etf-flows"]


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7272 - the switch: Massive OFF for a first group of eight engines, %s (APPLY, once)" % now.isoformat(timespec="seconds"))
        r.section("1. before (dry-run view: nothing written yet)")
        check(MS.VERSION == "1.8.0" and "off" in MS.MODES and MS.SWITCH_KEY == "data/warm/polygon-full/_switch.json", "the repo's stand-in is %s and knows the mode" % MS.VERSION)
        try:
            before = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        except Exception as e:                      # noqa: BLE001
            before = {}
            r.log("the switch could not be read: %s" % type(e).__name__)
        r.log("the switch before: massive=%s | only %s | except %s | modes %s | set_by %s at %s" % (
            before.get("massive"), before.get("only"), before.get("except"), before.get("modes"), before.get("set_by"), before.get("set_at")))
        check(before.get("massive") == "first" and before.get("only") is None and before.get("except") == EXCEPT and not before.get("modes")
              and before.get("set_by") == "ops_7205_warehouse_first_whole_fleet", "the switch is as ops 7205 left it (first for the whole fleet, the daily report excepted, nobody off)")

        for fn in GROUP:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                check(at >= DEPLOYED_AFTER and cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active",
                      "%s carries code deployed %s UTC (stand-in 1.8.0)" % (fn, at.strftime("%m-%d %H:%M")))
            except Exception as e:                  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))

        doc = {"massive": "first", "except": EXCEPT, "modes": {fn: "off" for fn in GROUP}, "set_at": now.isoformat(timespec="seconds"), "set_by": NAME,
               "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; "
                          "the engines named in modes run with Massive OFF (the warehouse alone; what it does not hold is refused in the engine and logged once); "
                          "the engine named in except stays in auto (Massive first, the warehouse on a refusal)",
               "whole_fleet_first_since": before.get("set_at"),
               "to_go_back": {"massive": "first", "except": EXCEPT}}
        body = json.dumps(doc, indent=1).encode()

        # what the stand-in decides under the new object, engine by engine (the repo's module is the fleet's 1.8.0)
        real_raw, saved = MS._raw, os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
        decided = {}
        try:
            MS._raw = lambda key: body if key == MS.SWITCH_KEY else real_raw(key)
            for fn in GROUP + OTHERS + EXCEPT:
                os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
                MS._switch["at"] = 0
                decided[fn] = MS.mode()
        finally:
            MS._raw = real_raw
            MS._switch["at"] = 0
            if saved is None:
                os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
            else:
                os.environ["AWS_LAMBDA_FUNCTION_NAME"] = saved
        r.log("under the new object the stand-in decides: %s" % json.dumps(decided))
        check(all(decided[fn] == "off" for fn in GROUP) and all(decided[fn] == "first" for fn in OTHERS) and all(decided[fn] == "auto" for fn in EXCEPT),
              "the eight are off, every other sampled engine stays first, the daily report stays in auto")
        if fails:
            r.fail("nothing was written")
            return 1

        r.section("2. the write")
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        after = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(after == doc, "the switch object now reads back as written (%d bytes): %d engines off" % (len(body), len(after.get("modes") or {})))
        r.log("each engine reads the switch at most every five minutes; its next own run is the proof (ops 7139 section 3b, ops 7274)")
        r.kv(off=len(GROUP), failed_checks=len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
