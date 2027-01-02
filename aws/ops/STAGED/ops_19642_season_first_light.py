"""ops 19642 - Season's first reading: starts the engine until every history is banked, then reads the documents back.  Counts, and the
S&P 500's own row, only."""
from pathlib import Path
import gzip
import json
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN, B = "justhodl-season", "justhodl-dashboard-live"
lam, s3, logs, sch = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "s3", "logs", "scheduler"))


def get(key):
    b = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


with report("ops_19642_season_first_light") as r:
    c = lam.get_function_configuration(FunctionName=FN)
    r.kv(modified=c["LastModified"], memory=c["MemorySize"], timeout=c["Timeout"], arch=c["Architectures"])
    try:
        s = sch.get_schedule(Name="justhodl-season-daily")
        r.log("schedule %s %s" % (s["ScheduleExpression"], s["State"]))
    except Exception as e:  # noqa: BLE001
        r.log("schedule: %s" % type(e).__name__)
    for turn in range(3):
        t0 = int(time.time() * 1000)
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        end = None
        while time.time() * 1000 - t0 < 930000 and not end:
            time.sleep(12)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=t0)["events"]
            except Exception:  # noqa: BLE001
                continue
            end = next((e["message"] for e in ev if e["message"].startswith("REPORT")), None)
        said = [e["message"].strip() for e in ev if not e["message"].startswith(("START", "END", "INIT", "REPORT"))]
        for x in said[-14:]:
            r.log(x[:300])
        r.log((end or "no end seen").replace("\t", " ").strip()[:260])
        if any("published:" in x for x in said) or not any("wait for the next run" in x for x in said):
            break
    d = get("data/season.json")
    r.log(json.dumps({k: d[k] for k in ("version", "generated_at", "as_of", "running", "focus_label", "names", "stocks", "funds", "too_short", "tally", "live", "elapsed_seconds")}))
    r.log("S&P 500: " + json.dumps(d["calendar"][0]))
    m = get("data/season/m/1.json")
    r.log("January rows %d, cols %s" % (len(m["rows"]), m["cols"]))
