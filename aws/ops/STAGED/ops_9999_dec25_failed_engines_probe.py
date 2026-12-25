"""ops 9999 (read only) - the Dec 25 freshness and fleet mails name bis-xru, port-cargo, trade-nowcast (failing) and
boom-stage, fifx-vol-migration, ka-metrics (dead letters). For each: settings, the error lines of its logs since
Dec 24 00:00 UTC, run outcomes, and the write time of its outputs. Nothing is invoked or changed. Query strings are cut."""
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
FNS = ["justhodl-trade-nowcast", "justhodl-bis-xru", "justhodl-port-cargo", "justhodl-boom-stage", "justhodl-fifx-vol-migration", "justhodl-ka-metrics"]
OUT = {"justhodl-trade-nowcast": ["data/trade-nowcast.json"], "justhodl-bis-xru": ["data/bis-xru.json", "data/bis-xru/latest.json"],
       "justhodl-port-cargo": ["data/port-cargo.json"], "justhodl-boom-stage": ["data/boom-stage.json"],
       "justhodl-fifx-vol-migration": ["data/fifx-vol-migration.json"], "justhodl-ka-metrics": ["data/ka-metrics.json", "data/ka-analysis.json"]}
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    start = int(time.mktime(time.strptime("2026-12-24 00:00", "%Y-%m-%d %H:%M")) * 1000) - time.timezone * 1000
    with report("ops_9999_dec25_failed_engines_probe") as r:
        r.heading("ops 9999 - why six engines failed or dead-lettered on Dec 24-25")
        for fn in FNS:
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.kv(fn=fn, arch=",".join(c.get("Architectures") or []), runtime=c.get("Runtime"), modified=c.get("LastModified"),
                     timeout=c.get("Timeout"), memory=c.get("MemorySize"), state=c.get("State"), handler=c.get("Handler"),
                     layers=len(c.get("Layers") or []))
            except Exception as e:
                r.warn("config: %s" % type(e).__name__)
            for key in OUT.get(fn, []):
                try:
                    h = s3.head_object(Bucket=BUCKET, Key=key)
                    r.kv(fn=fn, key=key, written=h["LastModified"].isoformat(), bytes=h["ContentLength"])
                except Exception as e:
                    r.log("%s: %s" % (key, type(e).__name__))
            try:
                ev = []
                token = None
                for _ in range(6):
                    kw = {"logGroupName": "/aws/lambda/" + fn, "startTime": start, "limit": 500,
                          "filterPattern": '?Error ?error ?Traceback ?"Task timed out" ?REPORT ?failed ?Exception ?ImportError ?"Runtime."'}
                    if token:
                        kw["nextToken"] = token
                    out = logs.filter_log_events(**kw)
                    ev += out.get("events") or []
                    token = out.get("nextToken")
                    if not token:
                        break
                reports = [e for e in ev if e["message"].startswith("REPORT")]
                errs = [e for e in ev if not e["message"].startswith("REPORT")]
                r.kv(fn=fn, runs=len(reports), error_lines=len(errs))
                for e in reports[-3:]:
                    m = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", e["message"])
                    r.log("%s REPORT %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), m.groups() if m else e["message"][:120]))
                seen = set()
                for e in errs[-60:]:
                    msg = CUT.sub(r"\1?...", e["message"].strip())[:300]
                    sig = re.sub(r"\d", "", msg)[:120]
                    if sig in seen:
                        continue
                    seen.add(sig)
                    r.log("%s %s" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), msg))
                    if len(seen) >= 12:
                        break
            except Exception as e:
                r.warn("logs: %s" % type(e).__name__)


if __name__ == "__main__":
    main()
