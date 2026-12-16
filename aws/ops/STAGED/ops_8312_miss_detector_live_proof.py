"""ops 8312 - live proof of justhodl-miss-detector 1.1.0: confirm the deployed code, then run it once for each of the two
sessions its nights skipped (2026-12-14, then 2026-12-15, newest last so the summary is the newest session's) and read
what it wrote: data/misses/<day>.json, data/miss-summary.json, and every log line of the runs (no key may appear).
APPLY: two invocations; re-running only rewrites the same two days and the summary."""
from pathlib import Path
import base64
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-miss-detector"
DAYS = ["2026-12-14", "2026-12-15"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def doc(key):
        o = s3.get_object(Bucket=B, Key=key)
        return json.loads(o["Body"].read()), o["LastModified"].isoformat()

    with report("ops_8312_miss_detector_live_proof") as r:
        r.heading("ops 8312 - miss detector 1.1.0 live proof")
        cfg = lam.get_function_configuration(FunctionName=FN)
        r.kv(last_modified=cfg.get("LastModified"), code_sha=cfg.get("CodeSha256"), handler=cfg.get("Handler"), state=cfg.get("LastUpdateStatus"))
        before, at = doc("data/miss-summary.json")
        r.kv(summary_before=at, summary_generated_before=before.get("generated_at"))
        leaked = False
        for day in DAYS:
            r.section("run for " + day)
            t0 = time.time()
            out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=json.dumps({"date": day}).encode())
            payload = out["Payload"].read().decode()
            tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
            if re.search(r"apiKey|apikey=|api_key", tail + payload):
                leaked = True
            r.kv(status=out.get("StatusCode"), function_error=out.get("FunctionError"), seconds=round(time.time() - t0, 1))
            r.log("answer: " + payload[:600])
            for line in tail.splitlines():
                if line.startswith(("START", "END", "REPORT")) or "[miss]" in line or "massive" in line.lower() or "Error" in line:
                    r.log("log: " + line[:300])
            try:
                d, at = doc("data/misses/%s.json" % day)
                t = d.get("totals") or {}
                r.kv(day_file_written=at, version=d.get("version"), generated_at=d.get("generated_at"),
                     candidates=t.get("candidates_scanned"), attributed=t.get("attributed_moves"), misses=t.get("true_misses"))
                r.log("sources: " + json.dumps(d.get("sources"))[:500])
                r.log("by category: " + json.dumps(t.get("by_category")))
                r.log("top misses: " + ", ".join("%s %+.1f%% %s" % (m["ticker"], m["move_pct"], m["category"]) for m in (d.get("misses") or [])[:8]))
            except Exception as e:  # noqa: BLE001
                r.fail("day file %s: %s" % (day, type(e).__name__))
        r.section("summary")
        after, at = doc("data/miss-summary.json")
        r.kv(summary_written=at, generated_at=after.get("generated_at"), version=after.get("version"))
        r.log("latest_session: " + json.dumps(after.get("latest_session")))
        r.log("30d totals: " + json.dumps(after.get("totals")))
        r.log("top recurring: " + json.dumps(dict(list((after.get("top_recurring_tickers") or {}).items())[:8])))
        r.log("near-miss monitor: " + json.dumps(after.get("near_miss_monitor"))[:300])
        if leaked:
            r.fail("a key-like parameter appeared in a log line or answer")
        elif after.get("generated_at") != before.get("generated_at") and after.get("version") == "1.1.0":
            r.ok("summary rewritten by 1.1.0; no key in any log line")
        else:
            r.fail("summary not rewritten by 1.1.0")


if __name__ == "__main__":
    main()
