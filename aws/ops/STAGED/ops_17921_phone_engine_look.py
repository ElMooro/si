#!/usr/bin/env python3
"""ops 17921 - read only: are the phone app's two engines what main holds, is the daily time as in the configuration,
and how far does the calendar look (one request). Changes nothing, starts nothing."""
import io
import json
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
FN = "justhodl-moves"


def main():
    import boto3
    lam, sch = boto3.client("lambda", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
    f = lam.get_function(FunctionName=FN)
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
    z2 = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(lam.get_function(FunctionName="justhodl-community")["Code"]["Location"], timeout=60).read()))
    print("calendar code as on main:", z2.read("cf_cal.py") == (ROOT / "aws/lambdas/justhodl-community/source/cf_cal.py").read_bytes())
    sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-community/source"))
    import cf_cal
    rows = cf_cal.fetch(boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip(), time.time())["rows"]
    print("calendar", len(rows), "rows, last day", rows[-1][0][:10], "US high after Jan 24:", sum(r[1] == "US" and r[3] == 3 and r[0] > "2027-01-25" for r in rows))
    src, want = ROOT / "aws" / "lambdas" / FN / "source", json.loads((ROOT / "aws" / "lambdas" / FN / "config.json").read_text())
    same = {p.name: p.name in z.namelist() and z.read(p.name) == p.read_bytes() for p in src.glob("*.py")}
    c = f["Configuration"]
    print("code of", c["LastModified"], "memory", c["MemorySize"], "timeout", c["Timeout"], "files as on main:", sum(same.values()), "of", len(same), [k for k, v in same.items() if not v])
    s = sch.get_schedule(Name=want["eventbridge_scheduler"]["schedule_name"])
    print("schedule", s["ScheduleExpression"], s["State"], "as on main:", s["ScheduleExpression"] == want["eventbridge_scheduler"]["cron"])


if __name__ == "__main__":
    main()
