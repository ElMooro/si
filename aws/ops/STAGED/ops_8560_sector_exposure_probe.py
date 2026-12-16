#!/usr/bin/env python3
"""ops 8560 - read-only probe for the Sector Exposure Research visuals.

Khalid, 2026-12-16: "Sector exposure Research needs visuals and heatmaps." Before the engine is written: which sector
histories reach 1996 (S&P 500 sector indexes at FMP and Yahoo), what the asset-performance bank holds for the sector ETFs,
and when the sector-tilt and sector-rotation schedules fire (tilt looked one session behind rotation).
"""
from pathlib import Path
import gzip, json, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8560_sector_exposure_probe"
B = "justhodl-dashboard-live"
IDX = ["^SP500-10", "^SP500-15", "^SP500-20", "^SP500-25", "^SP500-30", "^SP500-35", "^SP500-40", "^SP500-45",
       "^SP500-50", "^SP500-55", "^SP500-60"]


def get(url, hdr=None):
    req = urllib.request.Request(url, headers=hdr or {"User-Agent": "Mozilla/5.0 JustHodl"})
    return json.loads(urllib.request.urlopen(req, timeout=40).read())


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        r.heading("ops 8560 - sector exposure probe")
        r.section("FMP S&P 500 sector indexes (light, from 1990)")
        for s in IDX:
            try:
                j = get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=1990-01-01&to=2001-12-31&apikey=%s"
                        % (urllib.parse.quote(s), key))
                if isinstance(j, list) and j:
                    ds = sorted(x["date"] for x in j)
                    r.ok("%s %d rows %s..%s" % (s, len(j), ds[0], ds[-1]))
                else:
                    r.log("%s none: %s" % (s, json.dumps(j)[:160]))
            except Exception as e:
                r.log("%s error %s" % (s, str(e)[:160]))
        r.section("Yahoo S&P 500 sector indexes (daily, from 1990)")
        for s in IDX:
            try:
                j = get("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=631152000&period2=%d&interval=1d"
                        % (urllib.parse.quote(s), int(time.time())))
                res = j["chart"]["result"][0]
                ts = res.get("timestamp") or []
                cl = res["indicators"]["quote"][0].get("close") or []
                n = sum(1 for c in cl if c is not None)
                if ts:
                    a = time.strftime("%Y-%m-%d", time.gmtime(ts[0])); b = time.strftime("%Y-%m-%d", time.gmtime(ts[-1]))
                    gaps = [ts[i + 1] - ts[i] for i in range(min(len(ts) - 1, 400))]
                    r.ok("%s %d closes %s..%s first-gap-median %s s" % (s, n, a, b, sorted(gaps)[len(gaps) // 2] if gaps else None))
                else:
                    r.log("%s no timestamps" % s)
            except Exception as e:
                r.log("%s error %s" % (s, str(e)[:160]))
            time.sleep(0.6)
        r.section("asset-performance bank, sector ETFs")
        for s in ["^GSPC", "SPY", "XLK", "XLF", "XLV", "XLY", "XLP", "XLE", "XLI", "XLU", "XLB", "XLRE", "XLC", "RSP"]:
            k = "asset-performance-bank/v2/%s.json.gz" % urllib.parse.quote(s, safe="")
            try:
                d = json.loads(gzip.decompress(s3.get_object(Bucket=B, Key=k)["Body"].read()))
                rows = d.get("rows") or []
                r.ok("%s %d rows %s..%s src %s at %s" % (s, len(rows), rows[0][0] if rows else None, rows[-1][0] if rows else None, d.get("src"), d.get("at")))
            except Exception as e:
                r.log("%s %s" % (s, str(e)[:120]))
        r.section("schedules")
        try:
            sch = boto3.client("scheduler", region_name="us-east-1")
            for pre in ("justhodl-sector", "justhodl-rotation"):
                for x in sch.list_schedules(NamePrefix=pre, MaxResults=50).get("Schedules", []):
                    d = sch.get_schedule(Name=x["Name"], GroupName=x.get("GroupName", "default"))
                    r.log("%s %s %s state=%s" % (x["Name"], d.get("ScheduleExpression"), d["Target"]["Arn"].split(":")[-1], d.get("State")))
            ev = boto3.client("events", region_name="us-east-1")
            for x in ev.list_rules(NamePrefix="justhodl-sector").get("Rules", []):
                r.log("rule %s %s %s" % (x["Name"], x.get("ScheduleExpression"), x.get("State")))
        except Exception as e:
            r.log("schedule read: %s" % str(e)[:200])
        r.section("last tilt and rotation runs")
        logs = boto3.client("logs", region_name="us-east-1")
        for fn in ("justhodl-sector-tilt", "justhodl-sector-rotation"):
            try:
                st = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=6)
                for x in st.get("logStreams", []):
                    r.log("%s stream last %s" % (fn, time.strftime("%Y-%m-%d %H:%M", time.gmtime(x.get("lastEventTimestamp", 0) / 1000))))
            except Exception as e:
                r.log("%s logs: %s" % (fn, str(e)[:120]))


if __name__ == "__main__":
    main()
