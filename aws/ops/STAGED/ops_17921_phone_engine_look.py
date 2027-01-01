#!/usr/bin/env python3
"""ops 17921 - read only: is justhodl-moves 1.3.0 what runs, and is its daily time 23:52 UTC. Changes nothing, starts nothing."""
import io
import json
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
    src, want = ROOT / "aws" / "lambdas" / FN / "source", json.loads((ROOT / "aws" / "lambdas" / FN / "config.json").read_text())
    same = {p.name: p.name in z.namelist() and z.read(p.name) == p.read_bytes() for p in src.glob("*.py")}
    c = f["Configuration"]
    print("code of", c["LastModified"], "memory", c["MemorySize"], "timeout", c["Timeout"], "files as on main:", sum(same.values()), "of", len(same), [k for k, v in same.items() if not v])
    s = sch.get_schedule(Name=want["eventbridge_scheduler"]["schedule_name"])
    print("schedule", s["ScheduleExpression"], s["State"], "as on main:", s["ScheduleExpression"] == want["eventbridge_scheduler"]["cron"])


if __name__ == "__main__":
    main()
