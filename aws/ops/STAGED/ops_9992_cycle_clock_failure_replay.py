"""ops 9992 - read-only: the cycle clock failed on Dec 21 and Dec 22 23:30 UTC with its own message only
("Native cycle publication failed"). Reads both request journals (phase reached) and replays the snapshot and
compile steps from the repo's code against the live warehouse, showing the real exception. Nothing is written:
retain and publish are not called."""
from pathlib import Path
import json
import re
import sys
import traceback

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "aws" / "lambdas" / "justhodl-cycle-clock" / "source"
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(SRC), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
RUNS = ["7ff52f63-0a06-4828-a60a-8da490aada73", "1a81dc12-96cc-424b-84ae-908764151e61"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_9992_cycle_clock_failure_replay") as r:
        r.heading("ops 9992 - cycle clock failure replay")
        import cycle_research_store as S
        for rid in RUNS:
            try:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key=S.request_key(rid))["Body"].read())
                r.log("%s: status %s, phase %s, started %s" % (rid[:8], d.get("status"), d.get("phase"), d.get("started_at")))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s journal: %s" % (rid[:8], str(exc)[:120]))
        r.section("replay snapshot + compile")
        try:
            macro = S.snapshot(s3, BUCKET, S.SOURCES[0])
            legacy = {}
            for k in S.SOURCES[1:]:
                try:
                    legacy[k] = S.snapshot(s3, BUCKET, k)
                    r.log("snapshot %s ok" % k)
                except Exception as exc:  # noqa: BLE001
                    if not S.missing(exc):
                        r.warn("snapshot %s: %s: %s" % (k, type(exc).__name__, str(exc)[:200]))
                        raise
                    legacy[k] = None
                    r.log("snapshot %s missing" % k)
            inputs = {"contract": "cycle-native-inputs.v1", "macro": macro, "legacy": legacy, "generated_at": S.now()}
            out = S.compile_output(inputs, S.reader(s3, BUCKET))
            r.ok("compile ok: generated %s, quality %s" % (out.get("generated_at"), json.dumps(out.get("quality"), default=str)[:400]))
        except Exception:  # noqa: BLE001
            tb = traceback.format_exc()
            tb = re.sub(r"((?:api[_-]?key|apikey|token)=)[^&\s\"']+", r"\1***", tb, flags=re.I)
            for line in tb.splitlines()[-30:]:
                r.log(line[:300])
            r.warn("compile failed (see traceback)")


if __name__ == "__main__":
    main()
