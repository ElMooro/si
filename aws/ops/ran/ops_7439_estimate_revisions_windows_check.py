#!/usr/bin/env python3
"""ops 7439 - check run (Khalid, 2026-12-11, audit item 7). Ops 7438 showed FMP answers the 75-day calendar range with
only its last 4,000 rows (Feb 15-24). estimate-revisions 3.5.1 reads 11 consecutive 7-day windows. This invokes the
deployed engine once and records the date range and per-window counts it now holds. A finding ends green; only a probe
that could not run exits 1."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

BUCKET = "justhodl-dashboard-live"
ENGINES = [("justhodl-estimate-revisions", "data/estimate-revisions.json")]


def scalars(d):
    return {k: v for k, v in (d or {}).items() if not isinstance(v, (dict, list))}


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7439_estimate_revisions_catch_up") as r:
        r.heading("7439 - estimate revisions: 7-day calendar windows")
        for fn, key in ENGINES:
            r.section(fn)
            before = s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            cfg = lam.get_function_configuration(FunctionName=fn)
            r.log("deployed %s (code sha %s)" % (cfg["LastModified"], cfg["CodeSha256"][:12]))
            out = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = out["Payload"].read().decode("utf-8", "replace")
            r.log("invoke status %s error=%s returned %s" % (out["StatusCode"], out.get("FunctionError"), body[:400]))
            head = s3.head_object(Bucket=BUCKET, Key=key)
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            r.log("%s before %s, now %s; generated_at %s" % (key, before, head["LastModified"], doc.get("generated_at")))
            r.log("version %s tracked %s requested %s enriched %s observations %s lineage %s" % (doc.get("version"), doc.get("n_tracked"),
                  doc.get("n_requested_occurrences"), doc.get("n_fmp_enriched"), doc.get("n_estimate_observations"), doc.get("calendar_lineage")))
            ev = doc.get("calendar_evidence") or {}
            rows = doc.get("calendar_rows") or []
            dates = sorted(x.get("date") for x in rows if isinstance(x.get("date"), str))
            r.log("admitted dates %s to %s; windows %s; at row cap %s" % (dates[0] if dates else None, dates[-1] if dates else None,
                  ev.get("windows_requested"), ev.get("windows_at_row_cap")))
            r.log("first requested: %s" % [(x.get("ticker"), (doc.get("calendar_rows") or [{}])[x.get("calendar_index")].get("date")) for x in (doc.get("request_records") or [])[:8]])
            r.log("calendar received %s, excluded %s, admitted %s" % (ev.get("received_occurrences"), len(ev.get("excluded") or []), len(doc.get("calendar_rows") or [])))
            comps = [c for rec in doc.get("request_records") or [] for c in rec.get("comparisons") or []]
            r.log("comparisons with a prior: %d of %d" % (sum(c.get("status") == "observed_same_target_consensus_change" for c in comps), len(comps)))
            if head["LastModified"] > before:
                r.ok("%s published again" % fn)
            else:
                r.log("FINDING: %s did not publish" % fn)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print("probe could not run: %s: %s" % (type(exc).__name__, exc))
        sys.exit(1)
