"""ops 18426 - failing-engines task, Dec 29: the Dec 29 freshness notice called the ICI fund flow files overdue at a 39 h limit,
but ICI publishes weekly and the ici-flows-lane workflow last wrote them Dec 26 (success); its next release is due mid-week.
This op gives each a
limit that fits its rhythm in the monitor's own manifest (key_overrides), only ever lengthening one. A private backup
of the manifest is kept first. Nothing is invoked."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
KEY = "data/_freshness-manifest.json"
LIMITS = {                                   # hours; ALERT_RATIO 1.5 still applies on top
    "data/ici-flows.json": 192,                      # ICI weekly release; ici-flows-lane.yml runs Wed-Sat
    "data/ici-fund-flows.json": 192,                 # same release
}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18426_freshness_limits_ici_weekly") as r:
        r.heading("ops 18426 - freshness limits for the weekly ICI files")
        raw = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
        man = json.loads(raw)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        bk = "backups/freshness-manifest-%s.json" % stamp
        s3.put_object(Bucket=BUCKET, Key=bk, Body=raw, ContentType="application/json")
        r.log("backup kept privately under backups/ (%d bytes)" % len(raw))
        ov = man.setdefault("key_overrides", {})
        for k, h in LIMITS.items():
            old = ov.get(k)
            oldh = (old.get("max_age_h") if isinstance(old, dict) else old)
            try:
                oldh = float(oldh) if oldh is not None else None
            except (TypeError, ValueError):
                oldh = None
            if oldh is not None and oldh >= h:
                r.log("%s: kept %s h" % (k, oldh))
                continue
            if isinstance(old, dict):
                old["max_age_h"] = float(h)
            else:
                ov[k] = float(h)
            r.log("%s: %s -> %d h" % (k, oldh, h))
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(man, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()).get("key_overrides") or {}
        bad = [k for k in LIMITS if (back.get(k).get("max_age_h") if isinstance(back.get(k), dict) else back.get(k)) is None]
        r.kv(overrides=len(back), set_here=len(LIMITS), missing=len(bad))
        if bad:
            r.fail("not in the manifest after writing: %s" % bad)
            sys.exit(1)
        r.ok("limits in place; the next freshness run reads them")


if __name__ == "__main__":
    main()
