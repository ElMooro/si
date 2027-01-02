#!/usr/bin/env python3
"""ops 7181 - APPLY: the switch is set to "first" (the warehouse first, Massive only for what it does not hold) for a
FIRST GROUP of engines.  One small object is written; nothing else changes; no function is invoked.

Khalid, 2026-12-02: "Now rewire the engines to the new sources instead of massive and keep working so that we can
cancel massive subscription as soon as you are done".

    data/warm/polygon-full/_switch.json   {"massive": "first", "only": [...], ...}

Every engine reads the switch at most every five minutes.  An engine named in "only" then answers its Massive requests
from the warehouse first; every other engine stays as it was (Massive first, the warehouse on a refusal).
TO GO BACK: write {"massive": "auto"} to the same key (ops 7182 does exactly that) - nothing is ever deleted.

Not to be re-run as a check: ops 7139 reads the fleet's own runs.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7181_warehouse_first_switch_first_group"
BUCKET = "justhodl-dashboard-live"
DEPLOYED_AFTER = datetime(2026, 12, 3, 0, 0, tzinfo=timezone.utc)        # stand-in 1.5.0 reached the fleet after this
GROUP = ["justhodl-corporate-actions", "justhodl-crypto-ma200", "justhodl-etf-flows", "justhodl-upside-radar", "justhodl-supply-chain-graph",
         "justhodl-deal-scanner", "justhodl-market-internals", "justhodl-ma200-reclaim", "justhodl-risk-regime", "justhodl-spx-ma",
         "justhodl-sector-tilt", "justhodl-breadth-thrust", "justhodl-asset-compass", "justhodl-gap-metrics", "justhodl-price-redundancy",
         "justhodl-accumulation-radar", "justhodl-tape-reader", "justhodl-symbol-dictionary", "justhodl-stock-analyzer", "justhodl-financial-secretary"]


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
        r.heading("7181 - the switch: warehouse first for a first group of engines, %s (APPLY)" % now.isoformat(timespec="seconds"))
        check(MS.VERSION == "1.5.0" and "first" in MS.MODES and MS.SWITCH_KEY == "data/warm/polygon-full/_switch.json", "the repo's stand-in is %s and knows the mode" % MS.VERSION)
        try:
            before = s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read().decode("utf-8", "replace")[:400]
        except Exception as e:                      # noqa: BLE001
            before = "no switch object (%s): everyone runs in auto" % type(e).__name__
        r.log("the switch before: %s" % before)

        r.section("the first group")
        ready, not_ready = [], []
        for fn in GROUP:
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                (ready if at >= DEPLOYED_AFTER and cfg.get("LastUpdateStatus") == "Successful" else not_ready).append("%s (%s)" % (fn, at.strftime("%m-%d %H:%M")))
            except Exception as e:                  # noqa: BLE001
                not_ready.append("%s (%s)" % (fn, type(e).__name__))
        names = [x.split(" ")[0] for x in ready]
        r.log("carrying the new stand-in: %d of %d; left out of the group: %s" % (len(ready), len(GROUP), not_ready))
        if not check(len(names) >= 12, "at least twelve engines of the group carry stand-in 1.5.0"):
            r.fail("nothing was written")
            return 1

        doc = {"massive": "first", "only": names, "set_at": now.isoformat(timespec="seconds"), "set_by": NAME,
               "meaning": "the engines named here answer their Massive requests from the warehouse first; every other engine is unchanged",
               "to_go_back": {"massive": "auto"}}
        s3.put_object(Bucket=BUCKET, Key=MS.SWITCH_KEY, Body=json.dumps(doc, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=MS.SWITCH_KEY)["Body"].read())
        check(back.get("massive") == "first" and back.get("only") == names, "the switch as written and read back: first, for %d engines: %s" % (len(names), ", ".join(n.replace("justhodl-", "") for n in names)))
        r.kv(group=len(names), left_out=len(not_ready))
        (r.ok if not fails else r.fail)("the first group is on the warehouse first within five minutes of its next run" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
