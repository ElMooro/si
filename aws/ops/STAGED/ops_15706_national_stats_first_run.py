#!/usr/bin/env python3
"""ops 15706 - first live run of justhodl-national-stats (Khalid, 2026-12-22: TradingView's free sources missing from JustHodl).
Waits for the deploy, sets retries to 0, puts the daily schedule into the bucket's manifest (backup in the private bucket), runs once and
follows the status document.  --tail only: write each publisher's newest values for matching.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, PRIV, FN = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "justhodl-national-stats"
T0 = time.time()


def main():
    import boto3
    from ops_report import report
    fails = []
    with report("15706_national_stats_first_run") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok
        s3, lam, sch = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "scheduler"))
        ok = False
        while time.time() - T0 < 600 and not ok:                     # the run must use exactly the code in this commit
            try:
                g = lam.get_function(FunctionName=FN)
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=60).read()))
                ok = g["Configuration"].get("LastUpdateStatus") == "Successful" and all(z.read(f.name) == f.read_bytes() for f in (ROOT / "aws/lambdas" / FN / "source").glob("ns_*"))
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % type(e).__name__)
            if not ok:
                time.sleep(20)
        if not check(ok, "the engine is deployed"):
            sys.exit(1)
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        mine = [x for x in json.loads((ROOT / "config" / "schedule-manifest.json").read_text())["schedules"] if x["name"] == "justhodl-national-stats-daily"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if mine[0]["name"] not in {x["name"] for x in m.get("schedules", [])}:
            s3.put_object(Bucket=PRIV, Key="backups/national-stats-%s/schedule-manifest.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), Body=raw)
            m["schedules"] += mine
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.log("schedule added to the bucket's manifest")
        g = sch.get_schedule(Name=mine[0]["name"])
        check(g["State"] == "ENABLED" and g["ScheduleExpression"] == mine[0]["expr"], "schedule %s %s" % (g["State"], g["ScheduleExpression"]))

        def status():
            try:
                return json.loads(s3.get_object(Bucket=BUCKET, Key="data/national-stats.json")["Body"].read())
            except Exception:  # noqa: BLE001
                return {}
        started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"force": true}')
        d = {}
        while time.time() - T0 < 48 * 60:
            time.sleep(30)
            d = status()
            now_ = [p for p in d.get("publishers", []) if p.get("read_at", "") >= started]
            if len(now_) >= d.get("publishers_planned", 99) and not any(p.get("tables_left") for p in now_):
                break
        for p in d.get("publishers", []):
            r.log("%s: %s series, %s since 1996, last %s, %ss, tables %s failed %s left %s %s" % (p["slug"], p.get("series"), p.get("since_1996"), p.get("last"), p.get("seconds"), p.get("tables"), p.get("tables_failed"), p.get("tables_left"), p.get("last_error", "")))
            for e in (p.get("errors") or [])[:4]:
                r.log("    %s: %s" % (e[0], e[1]))
        check(d.get("publishers_live", 0) >= 34, "%s of %s publishers live, %s countries, %s series, %s observations" % (d.get("publishers_live"), d.get("publishers_planned"), len(d.get("countries", [])), d.get("series"), d.get("observations")))
        for p in d.get("publishers", []):
            try:
                b = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/natstats/%s/series.json.gz" % p["slug"])["Body"].read()))
            except Exception:  # noqa: BLE001
                continue
            t = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-27:]] for s in b["series"]]
            s3.put_object(Bucket=BUCKET, Key="data/natstats/_dev/tail/%s.json" % p["slug"], Body=json.dumps(t, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(problems=len(fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
