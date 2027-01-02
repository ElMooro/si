"""ops 9975 - read-only: why five engines finished without error but left their files unwritten (Dec 18 freshness mail).
global-flow-desk (money map), capital-inflows-countries, early-warning (china-fx, reserves, machinery-orders),
world-data, finra-agg. Prints S3 write times, each document's own date, and the engines' summary log lines."""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"

ENGINES = [
    ("justhodl-global-flow-desk", ["data/global-flow-map.json", "data/global-flow-map-funds.json", "data/global-flow-desk.json"],
     '?"[flow-map]" ?"[flow-research]" ?REPORT ?Task ?Error ?refused'),
    ("justhodl-capital-inflows-countries", ["data/capital-inflows-countries.json"], '?UNCHANGED ?DONE ?REPORT ?Error ?nothing'),
    ("justhodl-capital-inflows", [], '?REPORT ?Error ?DONE ?UNCHANGED ?published'),
    ("justhodl-early-warning", ["data/early-warning/china-fx.json", "data/early-warning/reserves.json",
                                "data/early-warning/machinery-orders.json", "data/early-warning.json"],
     '?china ?reserves ?cofer ?machinery ?Refused ?Waiting ?REPORT ?Error ?kept'),
    ("justhodl-world-data", ["data/world-data/index.json", "data/world-data/list.json"], '?UNCHANGED ?DONE ?REPORT ?Error ?skipped'),
    ("justhodl-finra-agg", ["data/finra-agg.json"], '?REPORT ?Error ?changed ?skipped ?lease ?dataset'),
]


def body_of(s3, key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    start = int((datetime.now(timezone.utc) - timedelta(hours=64)).timestamp() * 1000)
    with report("ops_9975_friday_stale_files_triage") as r:
        r.heading("ops 9975 - engines that ran clean but left files unwritten")
        for fn, keys, pat in ENGINES:
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("timeout %s memory %s last modified %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified")))
            except Exception as exc:  # noqa: BLE001
                r.warn("config: %s" % str(exc)[:150])
            for key in keys:
                try:
                    h = s3.head_object(Bucket=B, Key=key)
                    d = body_of(s3, key)
                    own = {k: d.get(k) for k in ("as_of", "generated_at", "version", "kept_from", "status", "stale", "reason") if isinstance(d, dict) and d.get(k) is not None}
                    r.log("%s written %s size %d own %s" % (key, h["LastModified"], h["ContentLength"], json.dumps(own, default=str)[:300]))
                    if key == "data/early-warning.json" and isinstance(d, dict):
                        for s in (d.get("sections") or d.get("cards") or []):
                            if isinstance(s, dict) and s.get("section") in ("china-fx", "reserves", "machinery-orders"):
                                r.log("  overview %s" % json.dumps({k: s.get(k) for k in ("section", "status", "as_of", "kept_from", "reason", "note")}, default=str)[:300])
                except Exception as exc:  # noqa: BLE001
                    r.warn("%s: %s" % (key, str(exc)[:150]))
            try:
                o = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=start, filterPattern=pat, limit=200)
                ev = o.get("events", [])
                for e in ev[-45:]:
                    r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:400].strip())
                if not ev:
                    r.warn("no matching log lines in 64 h")
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s" % str(exc)[:150])


if __name__ == "__main__":
    main()
