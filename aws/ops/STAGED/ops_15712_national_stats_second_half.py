#!/usr/bin/env python3
"""ops 15712 - finish the first run of justhodl-national-stats: what its log says about the hand-over, then the publishers whose tables were
left, then each publisher's newest values for matching with the watchlist.  Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, FN = "justhodl-dashboard-live", "justhodl-national-stats"
T0 = time.time()


def main():
    import boto3
    from ops_report import report
    fails = []
    with report("15712_national_stats_second_half") as r:
        s3, lam, logs = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "logs"))
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((time.time() - 5400) * 1000), limit=10000)["events"]
            for e in ev:
                m = e["message"].strip()
                if not m.startswith('{"slug"') and not m.startswith("INIT"):
                    r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), m[:300]))
        except Exception as e:  # noqa: BLE001
            r.log("log: %s" % str(e)[:200])

        def status():
            return json.loads(s3.get_object(Bucket=BUCKET, Key="data/national-stats.json")["Body"].read())
        d = status()
        left = [p["slug"] for p in d["publishers"] if p.get("tables_left")]
        r.log("left: %s" % left)
        if left:
            started = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"only": left}).encode())
            while time.time() - T0 < 17 * 60:
                time.sleep(20)
                d = status()
                if all(p.get("read_at", "") >= started for p in d["publishers"] if p["slug"] in left):
                    break
        for p in d["publishers"]:
            if p.get("tables_left") or p["slug"] in left or p.get("last_error"):
                r.log("%s: %s series, %s since 1996, last %s, %ss, tables %s failed %s left %s %s" % (p["slug"], p.get("series"), p.get("since_1996"), p.get("last"), p.get("seconds"), p.get("tables"), p.get("tables_failed"), p.get("tables_left"), p.get("last_error", "")))
        ok = d["publishers_live"] >= 37 and not any(p.get("tables_left") for p in d["publishers"])
        (r.ok if ok else r.fail)("%s of %s publishers live, %s countries, %s series, %s observations" % (d["publishers_live"], d["publishers_planned"], len(d["countries"]), d["series"], d["observations"]))
        if not ok:
            fails.append("left")
        for p in d["publishers"]:
            b = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/natstats/%s/series.json.gz" % p["slug"])["Body"].read()))
            t = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-27:]] for s in b["series"]]
            s3.put_object(Bucket=BUCKET, Key="data/natstats/_dev/tail/%s.json" % p["slug"], Body=json.dumps(t, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(problems=len(fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
