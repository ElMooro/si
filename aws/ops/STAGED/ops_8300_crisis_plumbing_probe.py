"""ops 8300 - read-only probe for the Crisis Plumbing Research fix (Khalid, 2026-12-16 05:02 UTC: "this engine needs
your attention and you need to add visuals to help digest the data easier").

Reads, changes nothing: the crisis refresh rule and the daily report rule, when the daily report actually ran and
finished over the last 10 days (logs), when data/report-measurements.json and data/crisis-plumbing.json were written
(object versions when the bucket keeps them), and how far back the site's resolver serves each FRED series the page
measures (for the since-1996 charts)."""
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ["ANFCI", "BAMLC0A0CM", "BAMLC0A4CBBB", "BAMLEM4BRRBLCRPIOAS", "BAMLEMCBPIOAS", "BAMLH0A0HYM2", "BAMLH0A1HYBB",
       "BAMLH0A2HYB", "BAMLH0A3HYC", "BUSLOANS", "CCSA", "DEXBZUS", "DEXCHUS", "DEXJPUS", "DEXKOUS", "DEXUSEU", "DFII10",
       "DGS10", "DGS3MO", "DPCREDIT", "DPSACBW027SBOG", "DRTSCILM", "DRTSCLCC", "DTB3", "DTWEXAFEGS", "DTWEXBGS",
       "DTWEXEMEGS", "ECBESTRVOLWGTTRMDMNRT", "ICSA", "IORB", "IOER", "IR3TIB01JPM156N", "KCFSI", "NFCI", "NFCICREDIT",
       "NFCILEVERAGE", "NFCINONFINLEVERAGE", "NFCIRISK", "OBFR", "PERMIT", "RECPROUSM156N", "RRPONTSYD", "SAHMREALTIME",
       "SOFR", "STLFSI4", "T10Y2Y", "T10Y3M", "T10YIE", "TOTBKCR", "WTREGEN", "DTWEXB", "DTWEXM", "DTWEXO", "TWEXB",
       "EFFR", "DFF", "TEDRATE", "DCPF3M", "DCPN3M", "WRESBAL", "WALCL", "RRPONTSYAWARD", "STLFSI", "IR3TIB01EZM156N"]


def served(sid):
    url = RESOLVER + "/series?id=" + urllib.parse.quote("fred:" + sid)
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl-ops/1.0"}), timeout=60) as resp:
                doc = json.loads(resp.read())
            rows = doc.get("obs") or doc.get("bars") or []
            ds = []
            for row in rows:
                d = row[0] if isinstance(row, list) else (row.get("time") or row.get("date"))
                if d:
                    ds.append(str(d)[:10])
            return len(ds), (min(ds) if ds else None), (max(ds) if ds else None), sorted(doc.keys())[:8]
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (attempt + 1))
    return None, None, None, str(last)[:80]


with report("ops_8300_crisis_plumbing_probe") as r:
    ev = boto3.client("events", region_name="us-east-1")
    for rule in ("justhodl-crisis-plumbing-refresh", "justhodl-daily-v3"):
        try:
            d = ev.describe_rule(Name=rule)
            t = ev.list_targets_by_rule(Rule=rule)["Targets"]
            r.log("rule %s: %s %s -> %s" % (rule, d.get("ScheduleExpression"), d.get("State"),
                                           [x["Arn"].split(":")[-1] for x in t]))
        except Exception as e:  # noqa: BLE001
            r.warn("rule %s not read: %s" % (rule, str(e)[:120]))
    logs = boto3.client("logs", region_name="us-east-1")
    since = int((datetime.now(timezone.utc) - timedelta(days=10)).timestamp() * 1000)
    for fn in ("justhodl-daily-report-v3", "justhodl-crisis-plumbing"):
        try:
            got, token = [], None
            while True:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=since, filterPattern='"REPORT RequestId"')
                if token:
                    kw["nextToken"] = token
                res = logs.filter_log_events(**kw)
                got += res.get("events", [])
                token = res.get("nextToken")
                if not token or len(got) > 200:
                    break
            for e in got[-14:]:
                end = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc)
                msg = e["message"]
                dur = msg.split("Duration:")[1].split("ms")[0].strip() if "Duration:" in msg else "?"
                start = end - timedelta(milliseconds=float(dur)) if dur != "?" else None
                r.log("%s run: start %s end %s (%s s)" % (fn, start.strftime("%m-%d %H:%M:%S") if start else "?",
                                                        end.strftime("%m-%d %H:%M:%S"), round(float(dur) / 1000) if dur != "?" else "?"))
        except Exception as e:  # noqa: BLE001
            r.warn("logs %s: %s" % (fn, str(e)[:120]))
    s3 = boto3.client("s3", region_name="us-east-1")
    for key in ("data/report-measurements.json", "data/crisis-plumbing.json"):
        try:
            vs = s3.list_object_versions(Bucket=BUCKET, Prefix=key, MaxKeys=40).get("Versions", [])
            vs = [v for v in vs if v["Key"] == key]
            r.log("%s versions kept: %d; latest writes: %s" % (key, len(vs), ", ".join(
                v["LastModified"].strftime("%m-%d %H:%M:%S") for v in vs[:12])))
        except Exception as e:  # noqa: BLE001
            r.warn("versions %s: %s" % (key, str(e)[:120]))
    r.section("Resolver depth per series")
    for sid in IDS:
        n, a, b, k = served(sid)
        r.log("%s: %s obs, %s .. %s %s" % (sid, n, a, b, "" if n else k))
    r.ok("probe done")
