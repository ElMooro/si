"""ops 9979 - the Dec 18 freshness notice called seven documents overdue whose engines ran clean every day (ops 9975/9976):
they are written only when their monthly or quarterly source changes (capital inflows by country as of 2026-10-01,
China FX and machinery orders monthly, reserves quarterly, world data index and list, the FINRA roll-up). The monitor's
flat 39-hour limit fits a document rewritten daily, not these. This op gives each a limit that fits its source, in the
monitor's own manifest (key_overrides), only ever lengthening one. A private backup of the manifest is kept first.
Dead engines are still caught by the fleet monitor (runs and errors), which this does not touch. Nothing is invoked."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
KEY = "data/_freshness-manifest.json"
LIMITS = {                                   # hours; ALERT_RATIO 1.5 still applies on top
    "data/capital-inflows-countries.json": 960,      # monthly source, ~40 days
    "data/early-warning/china-fx.json": 960,         # monthly
    "data/early-warning/machinery-orders.json": 960,  # monthly
    "data/early-warning/reserves.json": 2400,        # quarterly, ~100 days
    "data/world-data/index.json": 2400,              # rewritten when IMF / World Bank data change
    "data/world-data/list.json": 2400,
    "data/finra-agg.json": 192,                      # re-added when a FINRA dataset file changes (weekly / twice a month)
}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_9979_freshness_limits_for_monthly_files") as r:
        r.heading("ops 9979 - freshness limits for write-on-change monthly files")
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
