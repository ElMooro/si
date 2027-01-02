"""ops 18413 (read only) - failing-engines task, Dec 27: the newly overdue files of the Dec 27 freshness notice, each with its age,
when it was last written and whether its engine shows errors. Reads data/_freshness-monitor.json and object dates only."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    doc = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/_freshness-monitor.json")["Body"].read())
    with report("ops_18413_freshness_new_overdue") as r:
        r.heading("ops 18413 - newly overdue files")
        r.kv(generated=str(doc.get("generated_at")), fields=",".join(sorted(doc))[:400])
        for name in sorted(doc):
            v = doc[name]
            if isinstance(v, list) and v and isinstance(v[0], dict):
                r.section("%s (%d)" % (name, len(v)))
                r.log("row fields: " + ",".join(sorted(v[0]))[:300])
                for row in v[:45]:
                    key = row.get("key") or row.get("s3_key") or ""
                    lm = ""
                    try:
                        lm = s3.head_object(Bucket="justhodl-dashboard-live", Key=key)["LastModified"].strftime("%a %m-%d %H:%M") if key else ""
                    except Exception as e:  # noqa: BLE001
                        lm = type(e).__name__
                    short = {k: row[k] for k in row if k in ("status", "age_h", "age_hours", "threshold_h", "max_age_h", "engine", "writer", "new", "engine_trouble", "reason")}
                    r.log("%s last=%s %s" % (key, lm, json.dumps(short, default=str)[:220]))


if __name__ == "__main__":
    main()
