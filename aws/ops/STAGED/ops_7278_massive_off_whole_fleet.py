#!/usr/bin/env python3
"""ops 7278 - APPLY, ONCE: Massive is switched OFF for the WHOLE FLEET, two engines apart. One small object is written;
nothing else changes; no function is invoked. NEVER re-run as a check: ops 7139 (section 3b) and ops 7274 read it.
NOT BEFORE the first group's own runs with Massive off have been read (ops 7272, then ops 7139 + ops 7274).

Khalid, 2026-12-06: "Ok now keep finishing the massive stuff so we can cancel it".

    data/warm/polygon-full/_switch.json   {"massive": "off", "except": [...], "modes": {...}}

Every engine that carries the stand-in (1.8.0) then answers its Massive requests from the warehouse ALONE. What the
warehouse does not hold is refused inside the engine (HTTP 403 as a closed account answers; HTTP 404 for the bars of
one name nobody keeps) and each kind refused is logged once. This is the day the account ends, rehearsed while it is
still open - so anything that goes missing can be seen and put back with one write.

Apart:
  justhodl-daily-report-v3   stays in auto (Massive first, the warehouse on a refusal): its research archive names its
                             provider, and it turns to the warehouse by itself the day Massive refuses (ops 7187)
  justhodl-symdir            stays in auto (ops 7282): one of its lanes compares an identifier in Massive's stock list
                             with its own spine, and the warehouse's list carries none; it reads the warehouse's
                             lists through its own entry module the day Massive refuses (rehearsed, ops 7283)
  justhodl-risk-regime       stays on warehouse first: it is the one engine still handed option chains by Massive,
                             and options are set aside by Khalid until he decides on a source
The evidence lanes (the price engine's Polygon rows, the prospective evaluator) are left to Massive by the stand-in
itself in every mode; the banks do not carry the stand-in. Neither is touched by the switch.

The first lines are the dry-run view; the write follows only when every check passes.
TO GO BACK: ops 7273 writes the object as ops 7205 left it (warehouse first for everyone, nobody off).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7278_massive_off_whole_fleet"
BUCKET = "justhodl-dashboard-live"
DEPLOYED_AFTER = datetime(2026, 12, 6, 22, 59, tzinfo=timezone.utc)      # fleet deploy #9 (stand-in 1.8.0)
EXCEPT = ["justhodl-daily-report-v3", "justhodl-symdir"]
FIRST = ["justhodl-risk-regime"]
SAMPLE = ["justhodl-breadth-thrust", "justhodl-crypto-ma200", "justhodl-corporate-actions", "justhodl-bottom", "justhodl-katlin", "justhodl-market-internals",
          "justhodl-leaders", "justhodl-strength", "justhodl-etf-flows", "justhodl-sector-rotation", "justhodl-tradingview", "justhodl-options-gamma",
          "justhodl-stock-analyzer", "justhodl-portfolio-snapshot", "justhodl-chart-data"]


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
        r.heading("7278 - the switch: Massive OFF for the whole fleet, two engines apart, %s (APPLY, once)" % now.isoformat(timespec="seconds"))
        r.section("1. before (dry-run view: nothing written yet)")
        check(MS.VERSION == "1.8.0" and "off" in MS.MODES, "the repo's stand-in is %s and knows the mode" % MS.VERSION)
        try:
            before = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        except Exception as e:                      # noqa: BLE001
            before = {}
            r.log("the switch could not be read: %s" % type(e).__name__)
        was_off = sorted(k for k, v in (before.get("modes") or {}).items() if str(v).lower() == "off")
        r.log("the switch before: massive=%s | except %s | off: %s | set_by %s at %s" % (before.get("massive"), before.get("except"), was_off, before.get("set_by"), before.get("set_at")))
        check(before.get("massive") == "first" and sorted(before.get("except") or []) in (sorted(EXCEPT), ["justhodl-daily-report-v3"]) and len(was_off) == 8
              and before.get("set_by") == "ops_7272_massive_off_first_group",
              "the switch is as ops 7272 left it (first for the fleet, the first group of eight off; the directory excepted or not yet)")
        try:
            hours = (now - datetime.fromisoformat(str(before.get("set_at")))).total_seconds() / 3600
            check(hours >= 10, "the first group has had %.1f hours with Massive off" % hours)
        except Exception:                            # noqa: BLE001
            check(False, "the first group's start could not be read")

        late = []
        carriers = SAMPLE + FIRST + [fn for fn in EXCEPT if fn != "justhodl-symdir"]      # the directory's own deploy is not this op's condition
        for fn in carriers:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if not (at >= DEPLOYED_AFTER and cfg.get("LastUpdateStatus") == "Successful"):
                    late.append("%s (%s)" % (fn, at.strftime("%m-%d %H:%M")))
            except Exception as e:                  # noqa: BLE001
                late.append("%s (%s)" % (fn, type(e).__name__))
        check(not late, "%d sampled engines carry code deployed after the stand-in learned what off must say; not: %s" % (len(carriers) - len(late), late))

        doc = {"massive": "off", "except": EXCEPT, "modes": {fn: "first" for fn in FIRST}, "set_at": now.isoformat(timespec="seconds"), "set_by": NAME,
               "meaning": "every engine answers its Massive requests from the warehouse ALONE (what it does not hold is refused in the engine and logged once); "
                          "the engines named in modes stay on warehouse first (Massive still asked for what the warehouse does not hold); "
                          "the engines named in except stay in auto (Massive first, the warehouse on a refusal)",
               "first_group_off_since": before.get("set_at"), "except_added": before.get("except_added"),
               "to_go_back": {"massive": "first", "except": EXCEPT}}
        for carried in ("coin_day_final_after_hours", "coin_day_note"):          # settings of the switch that are not about who asks Massive
            if carried in before:
                doc[carried] = before[carried]
        body = json.dumps(doc, indent=1).encode()
        real_raw, saved = MS._raw, os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
        decided = {}
        try:
            MS._raw = lambda key: body if key == MS.SWITCH_KEY else real_raw(key)
            for fn in SAMPLE + FIRST + EXCEPT:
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
        check(all(decided[fn] == "off" for fn in SAMPLE) and all(decided[fn] == "first" for fn in FIRST) and all(decided[fn] == "auto" for fn in EXCEPT),
              "every sampled engine is off, risk-regime stays first, the daily report and the directory stay in auto")
        if fails:
            r.fail("nothing was written")
            return 1

        r.section("2. the write")
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        after = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(after == doc, "the switch object now reads back as written (%d bytes): massive=%s" % (len(body), after.get("massive")))
        r.log("each engine reads the switch at most every five minutes; its next own run is the proof (ops 7139 section 3b)")
        r.kv(failed_checks=len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
