#!/usr/bin/env python3
"""ops 9048 - (9047 found every check passes; its capture stopped at the first read-back) runs the engine's own
consumer layer once from here with the Lambda's own client settings (2 s connect, 3 s read, no retries) and real
writes: its retained copies under its private audit prefix and, if every step passes, data/short-interest-tickers.json.
Prints the exact error if it fails.  Earlier note: why justhodl-short-interest's consumer layer has skipped data/short-interest-tickers.json on
every run since at least Dec 4 ("[tickers-layer] skipped: ValueError", no message logged).

Rebuilds the layer here from the published head with the engine's own code, with every write captured instead of
sent, and prints the ValueError's message and where it was raised. Also lists the function's triggers and its
last five days of log lines. Nothing is written or changed.
"""
from pathlib import Path
import json
import sys
import traceback
from datetime import datetime, timezone, timedelta

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9048_short_list_run_layer"
SI = "justhodl-short-interest"
BUCKET = "justhodl-dashboard-live"


class Capture:
    """Reads pass through; writes are recorded and not sent."""
    def __init__(self, real):
        self.real, self.writes = real, []

    def put_object(self, **kw):
        self.writes.append({k: (v if k != "Body" else len(v)) for k, v in kw.items()})
        return {"ETag": '"captured"'}

    def __getattr__(self, name):
        if name.startswith(("put_", "delete_", "copy_")):
            raise RuntimeError("write %s blocked in this probe" % name)
        return getattr(self.real, name)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    with report(NAME) as r:
        sys.path.insert(0, str(ROOT / "aws" / "shared"))
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / SI / "source"))
        import lambda_function as L
        real = boto3.client("s3", region_name="us-east-1")
        cap = Capture(real)
        made = []

        def fake_client(service, **kw):
            c = boto3.session.Session().client(service, **kw)
            made.append(c)
            return c
        L.boto3 = type("B", (), {"client": staticmethod(fake_client)})
        ev = L.EvidenceStorage(real, L.publish_current)

        r.section("1. head")
        head = L.store.bounded(real.get_object(Bucket=BUCKET, Key=L.PUBLISHED_KEY)["Body"])
        packet = L.model.strict(head)
        r.log("contract %s, settlement %s, generated %s, counts %s, shards %d" % (
            packet.get("contract"), packet.get("settlement_date"), packet.get("generated_at"), json.dumps(packet.get("counts"))[:200],
            len(packet.get("record_shards") or {})))
        r.log("permissions %s" % {k: packet.get(k) for k in L.model.PERMISSIONS})

        r.section("2. run the layer with the Lambda client settings")
        result = {"published": True, "replay": packet.get("replay")}
        try:
            meta = L._publish_tickers_layer(ev, BUCKET, result, remaining_seconds=500)
            r.ok("layer built: %s" % json.dumps(meta)[:600])
        except Exception as e:  # noqa: BLE001
            tb = traceback.extract_tb(e.__traceback__)
            r.fail("%s: %s" % (type(e).__name__, str(e)[:400]))
            if e.__cause__ is not None:
                r.log("caused by %s: %s" % (type(e.__cause__).__name__, str(e.__cause__)[:300]))
            for fr in tb[-8:]:
                r.log("  at %s:%d %s | %s" % (Path(fr.filename).name, fr.lineno, fr.name, (fr.line or "")[:200]))
        try:
            h = real.head_object(Bucket=BUCKET, Key="data/short-interest-tickers.json")
            r.log("data/short-interest-tickers.json: %d bytes, written %s" % (h["ContentLength"], h["LastModified"]))
        except Exception as e:  # noqa: BLE001
            r.log("data/short-interest-tickers.json: %s" % type(e).__name__)

        r.section("3. triggers and recent logs")
        ev_c = boto3.client("events", region_name="us-east-1")
        try:
            arn = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName=SI)["FunctionArn"]
            for rule in ev_c.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []:
                d = ev_c.describe_rule(Name=rule)
                r.log("rule %s %s %s" % (rule, d.get("ScheduleExpression"), d.get("State")))
        except Exception as e:  # noqa: BLE001
            r.log("rules: %s" % type(e).__name__)
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            page = logs.filter_log_events(logGroupName="/aws/lambda/" + SI,
                                          startTime=int((datetime.now(timezone.utc) - timedelta(days=5)).timestamp() * 1000), limit=60)
            for e in page.get("events") or []:
                m = e["message"].strip()
                if "apikey" in m.lower():
                    continue
                r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), m[:300]))
        except Exception as e:  # noqa: BLE001
            r.log("logs: %s" % type(e).__name__)
    return 0


if __name__ == "__main__":
    sys.exit(main())
