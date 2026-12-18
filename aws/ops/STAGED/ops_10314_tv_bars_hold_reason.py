"""ops 10314 - READ-ONLY: why is justhodl-tv-bars held at reserved concurrency 0 (ops 10312: no invocations Dec 16-17,
36,654 throttles Dec 17)?  ops 8048 released it on Dec 15 23:51 UTC after Khalid's "Lift it".  This reads the spend
governor's ledger entry for tv-bars and symdir, and the trigger-cap breach records for Dec 16-18.  Changes nothing.

Khalid, 2026-12-17: "Fix and map everything so they cam show on my watchlist".
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
STATE_BUCKET = "justhodl-ops-private-857687956942"


def main():
    import boto3
    from boto3.dynamodb.conditions import Attr
    from ops_report import report
    with report("ops_10314_tv_bars_hold_reason") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        st = json.loads(s3.get_object(Bucket=STATE_BUCKET, Key="spend-governor/state.json")["Body"].read())
        led = st.get("ledger") or {}
        r.log("governor stage=%s, ledger entries=%d" % (st.get("stage"), len(led)))
        for k, v in sorted(led.items()):
            if "tv-bars" in k or "symdir" in k:
                r.log("ledger %s: %s" % (k, json.dumps(v, default=str)[:700]))
        lam = boto3.client("lambda", region_name="us-east-1")
        for fn in ("justhodl-tv-bars", "justhodl-symdir"):
            r.log("%s reserved now: %s" % (fn, lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")))
        tbl = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-event-breaker")
        for day in ("20261216", "20261217", "20261218"):
            for pk in ("called#justhodl-tv-bars#" + day, "self#justhodl-tv-bars#" + day, "out#justhodl-symdir#" + day):
                it = tbl.get_item(Key={"pk": pk}).get("Item")
                r.log("%s: %s" % (pk, json.dumps(it, default=str)[:300] if it else None))
        items, kw = [], {"FilterExpression": Attr("pk").begins_with("breach#2026121")}
        while True:
            page = tbl.scan(**kw)
            items += page.get("Items") or []
            if not page.get("LastEvaluatedKey"):
                break
            kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]
        for it in sorted(items, key=lambda x: x["pk"]):
            r.log("breach %s: %s" % (it["pk"], json.dumps({k: v for k, v in it.items() if k != "pk"}, default=str)[:500]))
        r.ok("read")


if __name__ == "__main__":
    main()
