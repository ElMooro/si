"""ops 7703 - read only. cycle-clock and macro-nowcast refused data/report-measurements.json on Dec 11-13 with
"Source definition differs: INDPRO", and the 2026-12-13 15:42 version compiled fine. List every version of that file
since 2026-12-08 and print the INDPRO measurement's series_id, unit, frequency, seasonal adjustment and date, plus the
fields the cycle-clock model expects, so the cause (provider metadata vs report code) is visible."""
import gzip
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-cycle-clock" / "source"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
KEY = "data/report-measurements.json"

with report("ops_7703_indpro_definition_history") as r:
    r.heading("ops 7703 - INDPRO definition across report-measurements versions (read only)")
    try:
        import cycle_research_model as m
        r.log("cycle-clock expects INDPRO: " + json.dumps(m.SPECS.get("INDPRO")))
    except Exception as e:
        r.warn("could not import the model: %s: %s" % (type(e).__name__, e))
    s3 = boto3.client("s3", region_name="us-east-1")
    since = datetime(2026, 12, 8, tzinfo=timezone.utc)
    vers = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=BUCKET, Prefix=KEY):
        for v in page.get("Versions", []):
            if v["Key"] == KEY and v["LastModified"] >= since:
                vers.append(v)
    vers.sort(key=lambda v: v["LastModified"])
    r.section("versions")
    for v in vers:
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=KEY, VersionId=v["VersionId"])["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            doc = json.loads(raw)
            ms = doc.get("measurements", {})
            row = ms.get("INDPRO") or {}
            keep = {k: row.get(k) for k in ("series_id", "unit", "frequency", "date", "value", "source", "provider")}
            keep["seasonal_adjustment_short"] = (row.get("definition") or {}).get("seasonal_adjustment_short")
            keep["definition_keys"] = sorted((row.get("definition") or {}).keys())
            others = {}
            for sid in ("PAYEMS", "CPIAUCSL", "PCEPILFE"):
                o = ms.get(sid) or {}
                others[sid] = [o.get("unit"), o.get("frequency"), (o.get("definition") or {}).get("seasonal_adjustment_short")]
            r.log("%s %d bytes generated_at=%s INDPRO=%s others=%s" % (
                v["LastModified"].strftime("%m-%d %H:%M"), v["Size"], doc.get("generated_at"), json.dumps(keep), json.dumps(others)))
        except Exception as e:
            r.warn("%s: %s: %s" % (v["LastModified"], type(e).__name__, e))
    r.ok("read %d versions" % len(vers))
