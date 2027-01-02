#!/usr/bin/env python3
"""ops 17902 - what the phone app's economic calendar stands on (Khalid, 2026-12-25: "economic calendar. For sure"):
  1. the feed engine's small role may also read the calendar key and one private file, nothing else;
  2. that file, release-history/us.json.gz: what every US release showed each time since 2014, from the surprise engine's own
     bank (the engine keeps it up to date every evening from now on);
  3. a look at the live calendar: is a figure there on its own day, which releases it names. Names and counts only: the
     figures are licensed to the owner and this report is public."""
from pathlib import Path
import collections
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-surprise-index" / "source"), str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    import boto3
    from ops_report import report
    import cf_cal
    before = load(ROOT / "aws/ops/STAGED/ops_17900_community_before_deploy.py", "before")
    surprise = load(ROOT / "aws/lambdas/justhodl-surprise-index/source/lambda_function.py", "surprise")
    fails = []
    with report("ops_17902_phone_calendar") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
        iam, ssm, s3 = (boto3.client(x, region_name="us-east-1") for x in ("iam", "ssm", "s3"))
        iam.put_role_policy(RoleName=before.ROLE, PolicyName="feed-only", PolicyDocument=json.dumps(before.MAY))
        got = iam.get_role_policy(RoleName=before.ROLE, PolicyName="feed-only")["PolicyDocument"]
        check("/justhodl/fmp/api-key" in json.dumps(got) and len(got["Statement"]) == 4, "role: the calendar key and one file more, nothing else")
        rows, months = surprise.load_bank(s3, None)
        w = surprise.write_us_history(s3, rows)
        check(w["releases"] > 60 and w["readings"] > 5000, f"history: {len(months)} months read, {w['releases']} releases, {w['readings']} readings")
        try:
            import urllib.request
            st = urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/release-history/us.json.gz", timeout=20).status
        except Exception as e:
            st = getattr(e, "code", type(e).__name__)
        check(st in (403, 404), f"history: closed to strangers ({st})")
        key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
        cal = cf_cal.fetch(key, time.time())["rows"]
        now = time.strftime("%Y-%m-%d %H:%M", time.gmtime())
        by = collections.Counter(x[1] for x in cal)
        r.log(f"calendar now {now} UTC: {len(cal)} rows, {dict(by)}, no hour given: {sum(x[0].endswith('00:00') or len(x[0]) < 16 for x in cal)}")
        due = [x for x in cal if x[0] < now and x[1] == "US" and x[5] is not None]
        r.log(f"US rows with a forecast whose hour has passed: {len(due)}, with their figure: {sum(x[6] is not None for x in due)}; latest without: {[x[0] + ' ' + x[2] for x in due if x[6] is None][-6:]}")
        names = collections.defaultdict(lambda: [0, set(), 0])
        for x in rows:
            if str(x.get("country")).upper() == "US" and str(x.get("date")) > "2025-06":
                n = names[surprise.S.series_name(x.get("event"))]
                n[0] += 1
                n[1].add(str(x.get("unit")))
                n[2] = max(n[2], {"high": 3, "medium": 2, "low": 1}.get(str(x.get("impact")).lower(), 0))
        for n, (c, u, i) in sorted(names.items(), key=lambda z: (-z[1][2], z[0])):
            r.log(f"{i} {c:3d} {'/'.join(sorted(u))}  {n}")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
