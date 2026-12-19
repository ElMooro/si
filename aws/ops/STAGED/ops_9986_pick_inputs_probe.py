"""ops 9986 - read-only: are the price banks the pick engines read stuck at Dec 16? Last rows of risk-engine-bank and
asset-performance-bank, the two engines' recent logs and runs, and the daily sell signals and risk-reward files."""
from pathlib import Path
import gzip
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def tail(doc):
        rows = doc.get("rows") or doc.get("bars") or doc.get("d") or doc.get("data") if isinstance(doc, dict) else doc
        if isinstance(rows, list):
            return rows[-2:]
        return {k: (v[-2:] if isinstance(v, list) else v) for k, v in list(doc.items())[:8]} if isinstance(doc, dict) else None

    with report("ops_9986_pick_inputs_probe") as r:
        r.heading("ops 9986 - pick engines' price banks")
        for pre in ("risk-engine-bank/v1/", "asset-performance-bank/v2/"):
            r.section(pre)
            keys = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=pre):
                keys += page.get("Contents", [])
            keys.sort(key=lambda o: o["LastModified"])
            r.log("%d objects; newest written %s; oldest written %s" % (len(keys), keys[-1]["LastModified"].strftime("%m-%d %H:%M") if keys else "-",
                                                                      keys[0]["LastModified"].strftime("%m-%d %H:%M") if keys else "-"))
            for o in [k for k in keys if re.search(r"/(SPY|\^GSPC|SPX|_state|_index|manifest)", k["Key"])][:5] + keys[-2:]:
                try:
                    d = get(o["Key"])
                    r.log("%s written %s: %s" % (o["Key"].split("/")[-1], o["LastModified"].strftime("%m-%d %H:%M"), json.dumps(tail(d), default=str)[:300]))
                except Exception as exc:  # noqa: BLE001
                    r.log("%s: %s" % (o["Key"], str(exc)[:80]))
        for fn in ("justhodl-risk-engine", "justhodl-asset-performance"):
            r.section(fn)
            for metric in ("Invocations", "Errors"):
                m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=now - timedelta(days=5), EndTime=now, Period=86400, Statistics=["Sum"])
                r.log("%s: %s" % (metric, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p["Sum"]) for p in sorted(m.get("Datapoints", []), key=lambda p: p["Timestamp"])) or "none"))
            ev, token, pages = [], None, 0
            while pages < 30:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(days=3)).timestamp() * 1000), limit=1000,
                          filterPattern='- "INIT_START" - "END RequestId" - "START RequestId" - "XRAY" - "Connection pool"')
                if token:
                    kw["nextToken"] = token
                o = logs.filter_log_events(**kw)
                ev += o.get("events", [])
                pages += 1
                token = o.get("nextToken")
                if not token:
                    break
            ev.sort(key=lambda e: e["timestamp"])
            r.log("%d lines" % len(ev))
            for e in ev[-30:]:
                r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), e["message"].strip()[:300]))
        r.section("daily files")
        for k in ("data/sell-signals.json", "data/risk-reward.json", "data/risk-engine.json", "data/asset-performance.json", "data/asset-picker.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
                raw = s3.get_object(Bucket=BUCKET, Key=k, Range="bytes=0-4095")["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = b""
                dates = re.findall(r'"(generated_at|as_of|updated_at|latest_close|last_close)"\s*:\s*"([^"]+)"', raw.decode("utf-8", "ignore"))[:4]
                r.log("%s written %s, own dates %s" % (k, h["LastModified"].strftime("%m-%d %H:%M"), dates))
            except Exception as exc:  # noqa: BLE001
                r.log("%s: %s" % (k, str(exc)[:80]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
