#!/usr/bin/env python3
"""ops 18030 - look only at what justhodl-direct-sources 1.2.0 wrote with some 590 more series (Khalid, 2026-12-25: "Try to improve
the number of data we get directly from sources"). Lists what is equal, what goes on after FRED stopped and what differs.  Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
NAME, FN = "ops_18030_direct_sources_look", "justhodl-direct-sources"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def look(r, check, doc):
    d, late = doc("data/direct-sources.json"), doc("data/direct-late.json")["series"]
    r.log("counts %s" % json.dumps(d["counts"]))
    r.section("files that did not answer")
    for k, f in d["files"].items():
        if f.get("error"):
            r.lines.append("- %s: %s" % (k, f["error"]))
    (ROOT / "aws/ops/reports/18026-direct-sources.json").write_text(json.dumps({"counts": d["counts"], "series": [{k: x.get(k) for k in ("id", "source", "first", "last", "fred_last", "same", "goes_on", "stopped_on_fred", "checked")} for x in d["series"]]}, separators=(",", ":")))
    r.section("neither the same as FRED nor carrying it on: id | source | native | shared | off | FRED last | value | own last | value | used")
    for x in d["series"]:
        if not x["same"] and not x.get("goes_on"):
            r.lines.append("|".join(str(x.get(k)) for k in ("id", "source", "native", "shared", "off", "fred_last", "fred_value", "last", "value", "used")))
    r.section("FRED's copy has stopped, the publisher goes on: id | FRED last | value | own last | value")
    for x in d["series"]:
        if x.get("stopped_on_fred"):
            r.lines.append("|".join(str(x.get(k)) for k in ("id", "fred_last", "fred_value", "last", "value")))
    st = [k for k, v in late.items() if v.get("whole")]
    r.log("late file: %d series, %d of them whole" % (len(late), len(st)))
    s = doc("data/warm/direct/s/%s.json.gz" % (st[0] if st else "GDP"))
    r.log("one of them: %s" % {k: v for k, v in s.items() if k != "obs"})
    c = d["counts"]
    check(c["same_as_fred"] + c["revised_since"] >= 0.97 * c["series"], "%d equal FRED and %d carry it on, of %d series" % (c["same_as_fred"], c["revised_since"], c["series"]))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    want = re.search(r'VERSION = "[^"]+", "([^"]+)"', (ROOT / "aws/lambdas" / FN / "source/lambda_function.py").read_text()).group(1)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:3000])
            if not ok:
                fails.append(text)
            return ok
        s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        look(r, check, doc)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
