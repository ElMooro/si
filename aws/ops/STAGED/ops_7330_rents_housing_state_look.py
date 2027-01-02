#!/usr/bin/env python3
"""ops 7330 - read only, re-runnable: what the rents and housing engine keeps after its own run.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing.

After the engine's first own run (16:40 UTC 2026-12-07): the objects under its folder with their write times, its
state (when the bureau's workbook was first seen, so the same workbook is not kept twice), and the reading's own
problems list. Nothing is written; no function is run; no provider is asked.
"""
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7330_rents_housing_state_look"
BUCKET, FOLDER = "justhodl-dashboard-live", "data/warm/rents-housing/"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7330 - rents and housing: what the engine keeps (read only)")
        rows = s3.list_objects_v2(Bucket=BUCKET, Prefix=FOLDER).get("Contents", [])
        for o in sorted(rows, key=lambda o: o["Key"]):
            r.log("%s | %s bytes | written %s UTC" % (o["Key"][len(FOLDER):], format(o["Size"], ","), o["LastModified"].strftime("%m-%d %H:%M")))
        originals = [o for o in rows if o["Key"].startswith(FOLDER + "original/")]
        (r.ok if len(originals) == 1 else r.fail)("the bureau's workbook as published is kept %d time(s)" % len(originals))

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        state = unpacked(FOLDER + "_state.json.gz")
        r.log("state: %s" % clean(json.dumps(state, ensure_ascii=False))[:900])
        doc = unpacked("data/rents-housing.json")
        r.log("the reading: generated %s, ok %s, problems %s, held %s" % (doc.get("generated_at"), doc.get("ok"), clean(json.dumps(doc.get("problems"))), clean(json.dumps(doc.get("held")))[:300]))
        (r.ok if doc.get("ok") and not doc.get("problems") else r.fail)("the reading carries no problem")


if __name__ == "__main__":
    main()
