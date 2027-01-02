"""ops 18434 - failing-engines task, Jan 1: the Jan 1 freshness notice called three files of the new energy map engine
overdue at a 39 h limit, but by its own design the state outline and the places list are read once and kept, and the gas
file is read again weekly (the engine's daily runs Dec 31 ran clean). This gives them limits that fit (state outline and
places 9000 h, gas 192 h, times the monitor's 1.5) in the monitor's own manifest, only ever lengthening one, after a
private backup. Nothing is invoked."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET, KEY = "justhodl-dashboard-live", "data/_freshness-manifest.json"
LIMITS = {"energy-map-bank/v1/outline.json": 9000, "energy-map-bank/v1/places.json": 9000, "energy-map-bank/v1/gas.json": 192}

def limits(r, s3):
    raw = s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    man = json.loads(raw)
    s3.put_object(Bucket=BUCKET, Key="backups/freshness-manifest-%s.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
                  Body=raw, ContentType="application/json")
    r.log("backup kept privately under backups/ (%d bytes)" % len(raw))
    ov = man.setdefault("key_overrides", {})
    for k, h in LIMITS.items():
        old = ov.get(k)
        oldh = old.get("max_age_h") if isinstance(old, dict) else old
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
    bad = [k for k in LIMITS if back.get(k) is None]
    if bad:
        r.fail("not in the manifest after writing: %s" % bad)
        sys.exit(1)
    r.ok("energy map limits in place")



def main():
    import boto3
    from ops_report import report
    with report("ops_18434_energy_map_limits") as r:
        r.heading("ops 18434 - energy map freshness limits")
        limits(r, boto3.client("s3", region_name="us-east-1"))


if __name__ == "__main__":
    main()
