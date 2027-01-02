"""ops 7704 - proof that the fixed engines run.

1. Replay cycle-clock and macro-nowcast with the repo code (now accepting Index 2022=100) against the measurements file
   as it was on 2026-12-12 18:43 UTC, when both refused it. Writes stay in memory.
2. One asynchronous run each of justhodl-proven-alpha, justhodl-morning-intelligence (its normal briefing goes to the
   owner), justhodl-portfolio-snapshot (alias live when present) and justhodl-signal-genealogy, deployed 18:52-18:54 UTC.
   Each is the run its schedule would make today. Then read each log group for up to 9 minutes for the REPORT line and
   any timeout, out-of-memory or traceback.
3. Ages of their output documents.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib
import importlib.util
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
RUNS = ("justhodl-proven-alpha", "justhodl-morning-intelligence", "justhodl-portfolio-snapshot", "justhodl-signal-genealogy")
BAD = ("Task timed out", "Runtime.OutOfMemory", "Traceback", "MemoryError", "[ERROR]", "errorMessage")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    cfg = Config(retries={"max_attempts": 6, "mode": "adaptive"}, connect_timeout=10, read_timeout=120)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    with report("ops_7704_failing_engines_live_proof") as r:
        r.heading("ops 7704 - live proof of the fixed engines")

        r.section("1. cycle-clock / nowcast replay on the Dec 12 measurements (repo code)")
        spec = importlib.util.spec_from_file_location("p7702", ROOT / "aws/ops/STAGED/ops_7702_cycle_nowcast_lambda_only_failure.py")
        p7702 = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(p7702)
        for p in (str(ROOT / "aws" / "shared"), str(ROOT / "aws/lambdas/justhodl-cycle-clock/source"),
                  str(ROOT / "aws/lambdas/justhodl-macro-nowcast/source")):
            sys.path.insert(0, p)
        at = datetime(2026, 12, 12, 18, 43, tzinfo=timezone.utc)
        for fn, mod, contract in p7702.ENGINES:
            r.log("%s as of %s" % (fn, at.isoformat()))
            p7702.replay(r, importlib.import_module(mod), p7702.AsOf(s3, at, r), contract)

        r.section("2. one run each")
        t0 = int(time.time() * 1000) - 5000
        for fn in RUNS:
            kw = {"FunctionName": fn, "InvocationType": "Event", "Payload": b"{}"}
            try:
                lam.get_alias(FunctionName=fn, Name="live")
                kw["Qualifier"] = "live"
            except Exception:  # noqa: BLE001
                pass
            try:
                resp = lam.invoke(**kw)
                r.log("%s invoked (%s) status=%s" % (fn, kw.get("Qualifier", "$LATEST"), resp["StatusCode"]))
            except Exception as exc:  # noqa: BLE001
                r.fail("%s invoke: %s" % (fn, exc))
        done, seen = set(), set()
        deadline = time.time() + 540
        while time.time() < deadline and len(done) < len(RUNS):
            time.sleep(20)
            for fn in RUNS:
                if fn in done:
                    continue
                try:
                    ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=t0, limit=500).get("events", [])
                except Exception as exc:  # noqa: BLE001
                    r.warn("%s logs: %s" % (fn, exc))
                    continue
                for e in ev:
                    msg = e["message"].strip()
                    if e["eventId"] in seen:
                        continue
                    if msg.startswith("REPORT") or any(b in msg for b in BAD):
                        seen.add(e["eventId"])
                        r.log("%s: %s" % (fn, msg.replace("\t", " ")[:300]))
                    if msg.startswith("REPORT"):
                        done.add(fn)
        for fn in RUNS:
            if fn in done:
                r.ok(fn + " finished a run")
            else:
                r.warn(fn + " no REPORT line within 9 minutes")

        r.section("3. output ages")
        now = datetime.now(timezone.utc)
        for key in ("data/proven-alpha.json", "learning/morning_run_log.json", "data/portfolio-snapshot.json",
                    "data/cycle-clock.json", "data/macro-nowcast.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                r.log("%s %.1f h old, %d bytes" % (key, (now - h["LastModified"]).total_seconds() / 3600, h["ContentLength"]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (key, exc))
        g = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/signal-genealogy", MaxKeys=60).get("Contents") or []
        for o in sorted(g, key=lambda o: o["LastModified"])[-6:]:
            r.log("genealogy %s %d bytes %.1f h old" % (o["Key"], o["Size"], (now - o["LastModified"]).total_seconds() / 3600))


if __name__ == "__main__":
    main()
