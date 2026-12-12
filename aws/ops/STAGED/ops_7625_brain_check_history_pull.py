#!/usr/bin/env python3
"""ops 7625 - brain check: pull the free monthly history the brain rules need and run the tests once (dry).

Khalid, 2026-12-12: check the brain notes' ideas "against history before implementing".
  A. reads the 36 monthly series in justhodl-brain-check's SERIES list through the data proxy (FRED, Yahoo)
  B. stores them as one public market-data file, data/brain-check/fixture-20261212.json.gz (prices and rates only;
     no note text), so the tests can be rerun and the rules tuned off the runner
  C. runs every rule's test dry and reports the verdicts, plus the new-note count (counts only)
Writes only that fixture file.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-brain-check" / "source"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7625_brain_check_history_pull"
BUCKET = "justhodl-dashboard-live"
KEY = "data/brain-check/fixture-20261212.json.gz"


def main():
    import boto3
    from ops_report import report
    import lambda_function as E
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        data, missing = E.fetch_all(log=r.log)
        for key in sorted(data):
            ks = sorted(data[key])
            r.log("%-10s %-28s %s .. %s (%d months)" % (key, E.SERIES[key][0], ks[0], ks[-1], len(ks)))
        for m in missing:
            r.warn("missing " + m)
        body = gzip.compress(json.dumps(data, separators=(",", ":")).encode())
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="application/json", ContentEncoding="identity",
                      CacheControl="public, max-age=300")
        r.ok("fixture %s (%d bytes, %d series)" % (KEY, len(body), len(data)))
        doc, _ = E.run(None, dry=True, data=data, log=r.log)
        doc["missing"] = missing
        r.kv(counts=json.dumps(doc["counts"]), firing=",".join(f["key"] for f in doc["firing_now"]) or "none")
        for x in doc["rules"]:
            h = x.get("halves") or [{}, {}]
            r.log("%-24s %-9s ev=%-3s 96-09 %s/%s  10-25 %s/%s  full diff %s  now %s" % (
                x["key"], x["verdict"], x.get("events"), h[0].get("diff"), h[0].get("events"), h[1].get("diff"),
                h[1].get("events"), (x.get("full") or {}).get("diff"), x.get("on_now")))
        it = doc.get("intake") or {}
        r.kv(intake_ok=it.get("ok"), notes_now=it.get("notes_now"), new_since_review=it.get("new_since_review"),
             tested_themes=json.dumps(it.get("tested_themes")), untested=json.dumps(it.get("untested_topics")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
