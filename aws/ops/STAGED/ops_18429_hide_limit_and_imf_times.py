"""ops 18429 - failing-engines task, Dec 31.
(1) Where to hide is a new engine (first daily run 12:25 UTC Dec 31). Its files carry the date of the last close it used,
    which is a day behind its run by design, so at the monitor's 08:00 UTC look that date is always about 56 h old (80 h
    on a Monday) against a 39 h limit. This gives its two files a limit that fits that rhythm (72 h, times the monitor's
    1.5) in the monitor's own manifest, only ever lengthening one, after a private backup.
(2) Read only: when the other engines that ask the IMF's PortWatch map service ran Dec 27-30, whether they were throttled,
    and at what time, to choose a quieter time for port cargo. Nothing is invoked."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET, KEY = "justhodl-dashboard-live", "data/_freshness-manifest.json"
LIMITS = {"data/where-to-hide.json": 72, "data/where-to-hide/all.json": 72}
FNS = ("justhodl-portwatch", "justhodl-trade-nowcast", "justhodl-real-economy-collector", "justhodl-port-cargo")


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
    r.ok("where to hide limits in place")


def imf_times(r, logs):
    a = int(datetime(2026, 12, 27, tzinfo=timezone.utc).timestamp() * 1000)
    for fn in FNS:
        runs, thr, done = {}, {}, {}
        token, pages = None, 0
        while pages < 40:
            kw = dict(logGroupName="/aws/lambda/" + fn, startTime=a, limit=10000)
            if token:
                kw["nextToken"] = token
            try:
                resp = logs.filter_log_events(**kw)
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (fn, type(e).__name__))
                break
            for ev in resp.get("events", []):
                m = ev.get("message", "")
                t = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc)
                d, hm = t.strftime("%m-%d"), t.strftime("%H:%M")
                if m.startswith("START"):
                    runs.setdefault(d, []).append(hm)
                elif "429" in m or "throttle" in m or "quota" in m:
                    thr.setdefault(d, []).append(hm)
                elif m.startswith("REPORT"):
                    done.setdefault(d, []).append(hm)
            token, pages = resp.get("nextToken"), pages + 1
            if not token:
                break
        for d in sorted(set(runs) | set(thr)):
            th = thr.get(d, [])
            r.log("%s %s starts %s; quota answers %d%s" % (fn, d, ",".join(runs.get(d, [])[:6]), len(th),
                                                          (" (%s to %s)" % (th[0], th[-1])) if th else ""))


def main():
    import boto3
    from ops_report import report
    with report("ops_18429_hide_limit_and_imf_times") as r:
        r.heading("ops 18429 - where to hide limits; IMF map service times")
        r.section("freshness limits")
        limits(r, boto3.client("s3", region_name="us-east-1"))
        r.section("IMF map service, Dec 27-31")
        imf_times(r, boto3.client("logs", region_name="us-east-1"))


if __name__ == "__main__":
    main()
