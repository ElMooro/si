"""ops 9994 - read-only: data/eps-revision-velocity.json is 54 MB (it passed 32 MB on Dec 21) and its engine refuses
to publish above 64 MB. Bytes per top-level field, counts of the growing lists, and the archived copies' sizes by day."""
from pathlib import Path
import json
import sys
from collections import defaultdict

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_9994_eps_revision_size_probe") as r:
        r.heading("ops 9994 - earnings revision file size")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/eps-revision-velocity.json")["Body"].read())
        sizes = sorted(((len(json.dumps(v, separators=(",", ":"), ensure_ascii=False)), k) for k, v in doc.items()), reverse=True)
        for n, k in sizes[:12]:
            v = doc[k]
            r.log("%s: %.2f MB (%s, %s items)" % (k, n / 1e6, type(v).__name__, len(v) if isinstance(v, (list, dict)) else "-"))
        cat = doc.get("estimate_baselines")
        if isinstance(cat, dict):
            r.log("estimate_baselines keys: %s" % list(cat)[:10])
            for k, v in list(cat.items())[:6]:
                r.log("  %s: %s %.2f MB" % (k, type(v).__name__, len(json.dumps(v)) / 1e6))
        recs = doc.get("request_records") or []
        if recs:
            rs = sorted(((len(json.dumps(x)), x.get("symbol") or x.get("ticker")) for x in recs), reverse=True)
            r.log("request_records %d, largest %s" % (len(recs), [(t, round(n / 1e3)) for n, t in rs[:5]]))
            r.log("record keys %s" % sorted(recs[0].keys()))
            x = max(recs, key=lambda x: len(json.dumps(x)))
            for k, v in sorted(x.items(), key=lambda kv: -len(json.dumps(kv[1])))[:6]:
                r.log("  largest record field %s: %.1f KB (%s items)" % (k, len(json.dumps(v)) / 1e3, len(v) if isinstance(v, (list, dict)) else "-"))
        r.log("n_estimate_observations %s, n_rating_observations %s, generated %s" % (doc.get("n_estimate_observations"), doc.get("n_rating_observations"), doc.get("generated_at")))
        r.section("archived copies by day")
        prev = doc.get("previous_publication") or {}
        r.log("previous_publication ref: %s" % json.dumps(prev)[:200])
        pre = (prev.get("key") or "").rsplit("/", 1)[0] + "/" if prev.get("key") else None
        if pre:
            by = defaultdict(list)
            n = 0
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=pre):
                for o in page.get("Contents", []):
                    by[o["LastModified"].strftime("%m-%d")].append(o["Size"])
                    n += 1
            r.log("%d archived objects under the archive prefix" % n)
            for d in sorted(by)[-12:]:
                r.log("%s: %d copies, largest %.1f MB" % (d, len(by[d]), max(by[d]) / 1e6))
        r.ok("probe done")


if __name__ == "__main__":
    main()
