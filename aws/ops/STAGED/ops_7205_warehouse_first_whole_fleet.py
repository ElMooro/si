#!/usr/bin/env python3
"""ops 7205 - APPLY: the switch is widened from the first group of 20 engines to the WHOLE FLEET, one engine excepted.
One small object is written; nothing else changes; no function is invoked.

Khalid, 2026-12-02: "Now rewire the engines to the new sources instead of massive and keep working so that we can
cancel massive subscription as soon as you are done".

    data/warm/polygon-full/_switch.json   {"massive": "first", "except": [...], ...}

Every engine that carries the stand-in then answers its Massive requests from the warehouse first and asks Massive
only for what the warehouse does not hold.

NOT BEFORE THE COIN FACTOR TABLE EXISTS. The warehouse's coin volume is worldwide (about 31 times Massive's venues
at the median coin, ops 7191); the stand-in brings it to Massive's level with the coin bank's factor table, written
by justhodl-exchange-bars at its own run (first one 00:20 UTC 2026-12-04; ops 7192 reads it). Without the table an
engine on "first" would be handed coin volume at another level. So this op REFUSES to write unless the table is in
the bucket, fresh, with factors for at least 100 coins including BTC and ETH. With it, justhodl-bottom and
justhodl-katlin (which keep their own coin series day by day) join with everyone else.

Excepted, staying as it was (Massive first, the warehouse on a refusal):
  justhodl-daily-report-v3   its research archive would name the warehouse as provider for the first time
                             (rehearsed, ops 7187); it joins once a live check of that archive is ready
The evidence lanes (price engine, prospective evaluator) are left to Massive by the stand-in itself in every mode.

The first group's own runs under "first" (ops 7139 section 3b, ops 7183, 2026-12-03 14:20-14:31 UTC): six engines
answered from the warehouse first, nine documents written since - none changed shape, no failure names the stand-in.

The first lines are the dry-run view (the switch before, the table, what the stand-in will decide for a sample of
engines under the new object); the write follows only when every check passes.
TO GO BACK: ops 7182 writes {"massive": "auto"} to the same key - nothing is ever deleted.

Not to be re-run as a check: ops 7139 reads the fleet's own runs.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7205_warehouse_first_whole_fleet"
BUCKET = "justhodl-dashboard-live"
CARRIES_EXCEPT_AFTER = datetime(2026, 12, 3, 1, 52, tzinfo=timezone.utc)   # fleet deploy #7 (stand-in 1.6.0 knows "except") was pushed then
EXCEPT = ["justhodl-daily-report-v3"]
TABLE_MAX_AGE_H, TABLE_MIN_COINS = 30.0, 100
SAMPLE = ["justhodl-bottom", "justhodl-katlin", "justhodl-daily-report-v3", "justhodl-etf-flows", "justhodl-market-internals",
          "justhodl-leaders", "justhodl-strength", "justhodl-sector-rotation", "justhodl-crypto-enricher", "justhodl-options-gamma"]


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
        r.heading("7205 - the switch: warehouse first for the whole fleet, one engine excepted, %s (APPLY)" % now.isoformat(timespec="seconds"))
        r.section("1. before (dry-run view: nothing written yet)")
        check(MS.VERSION == "1.7.0" and "first" in MS.MODES and MS.SWITCH_KEY == "data/warm/polygon-full/_switch.json", "the repo's stand-in is %s and knows the mode" % MS.VERSION)
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read()
            before = json.loads(raw)
        except Exception as e:                      # noqa: BLE001
            before = {}
            r.log("the switch could not be read: %s" % type(e).__name__)
        r.log("the switch before: massive=%s | only %s engine(s) | except %s | set_by %s at %s" % (
            before.get("massive"), len(before.get("only") or []) if before.get("only") is not None else None, before.get("except"),
            before.get("set_by"), before.get("set_at")))
        check(before.get("massive") == "first" and isinstance(before.get("only"), list) and len(before["only"]) == 20 and before.get("set_by") == "ops_7181_warehouse_first_switch_first_group",
              "the switch is as ops 7181 left it (first, for the first group of 20)")

        # the coin factor table: without it nobody is widened
        try:
            head = s3.head_object(Bucket=BUCKET, Key=MS.SCALE_KEY)
            raw_table = s3.get_object(Bucket=BUCKET, Key=MS.SCALE_KEY)["Body"].read()
            table = json.loads(gzip.decompress(raw_table) if raw_table[:2] == b"\x1f\x8b" else raw_table)
            coins = table.get("coins") or {}
            age_h = (now - head["LastModified"]).total_seconds() / 3600
            market = (table.get("market") or {}).get("k")

            def own(coin):
                hit = next((v for k, v in coins.items() if k.replace("X:", "") in (coin, coin + "USD")), None)
                return hit.get("k") if isinstance(hit, dict) else None
            r.log("the coin factor table: written %s (%.1f h ago), schema %s, %d coins, the market's factor %s, BTC %s, ETH %s, first keys %s" % (
                head["LastModified"].isoformat()[:19], age_h, table.get("schema"), len(coins), market, own("BTC"), own("ETH"), sorted(coins)[:4]))
            check(table.get("schema") == "coin-volume-scale.v1" and len(coins) >= TABLE_MIN_COINS and age_h <= TABLE_MAX_AGE_H
                  and isinstance(market, (int, float)) and 0 < market <= MS.SCALE_MAX
                  and all(isinstance(own(c), (int, float)) and 0 < own(c) <= MS.SCALE_MAX for c in ("BTC", "ETH")),
                  "the coin factor table is in the bucket, fresh, with factors for %d coins including BTC and ETH" % len(coins))
        except Exception as e:                      # noqa: BLE001
            check(False, "the coin factor table is not there yet (%s): the fleet is not widened before it exists" % type(e).__name__)

        for fn in EXCEPT + ["justhodl-bottom", "justhodl-katlin"]:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                check(at >= CARRIES_EXCEPT_AFTER and cfg.get("LastUpdateStatus") == "Successful",
                      "%s carries code deployed %s UTC (after the stand-in learned 'except')" % (fn, at.strftime("%m-%d %H:%M")))
            except Exception as e:                  # noqa: BLE001
                check(False, "%s could not be read: %s" % (fn, type(e).__name__))

        doc = {"massive": "first", "except": EXCEPT, "set_at": now.isoformat(timespec="seconds"), "set_by": NAME,
               "meaning": "every engine answers its Massive requests from the warehouse first and asks Massive only for what the warehouse does not hold; "
                          "the engine named in except stays as it was (Massive first, the warehouse on a refusal)",
               "first_group_since": before.get("set_at"),
               "to_go_back": {"massive": "auto"}}
        body = json.dumps(doc, indent=1).encode()

        # what the deployed stand-in decides under the new object, engine by engine (the repo's module is the fleet's 1.7.0)
        real_raw, saved = MS._raw, os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
        decided = {}
        try:
            MS._raw = lambda key: body if key == MS.SWITCH_KEY else real_raw(key)
            for fn in SAMPLE:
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
        check(all(decided[fn] == ("auto" if fn in EXCEPT else "first") for fn in SAMPLE), "the excepted engine stays in auto, every other sampled engine is first")
        if fails:
            r.fail("nothing was written")
            return 1

        r.section("2. the write")
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=body, ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(back.get("massive") == "first" and back.get("except") == EXCEPT and "only" not in back,
              "the switch as written and read back: first for every engine, except %s" % ", ".join(n.replace("justhodl-", "") for n in EXCEPT))
        r.kv(excepted=len(EXCEPT), set_at=doc["set_at"])
        (r.ok if not fails else r.fail)("every engine that carries the stand-in is on the warehouse first within five minutes of its next run" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
