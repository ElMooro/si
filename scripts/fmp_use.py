#!/usr/bin/env python3
"""How much of FMP's data plan the system used yesterday, by engine and by endpoint, and what is left of the 30 days.

The plan allows 150 GB of answers per rolling 30 days for the whole account; on 2027-01-01 it was used up and every engine was refused.
Every engine that asks FMP writes one line per burst of requests, "[fmp-guard] use {endpoint: [calls, bytes on the wire, bytes read]}"
(aws/shared/fmp_guard.py); the bulk bank keeps its own count in its state. This adds them up once a day, keeps the table privately
(data/warm/fmp/_use/<day>.json and days.json) and ends red, which mails the owner, when a day takes more than DAY_ALARM_GB or the 30 days
measured so far more than PLAN_ALARM_GB. It asks FMP nothing. Names of engines and byte counts only: no figure of FMP's is read or printed."""
import json
import re
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

BUCKET = "justhodl-dashboard-live"
ROOT = "data/warm/fmp/_use/"
BANK_STATE = "data/warm/fmp-bank/_state/state.json"
PLAN_GB, DAY_ALARM_GB, PLAN_ALARM_GB = 150.0, 4.0, 125.0
LINE = re.compile(r"\[fmp-guard\] use (\{.*\})")


def add_up(lines):
    """{engine: [message, ...]} -> ({engine: [calls, wire, read]}, {endpoint: [calls, wire, read]})"""
    engines, ends = defaultdict(lambda: [0, 0, 0]), defaultdict(lambda: [0, 0, 0])
    for name, messages in lines.items():
        for m in messages:
            got = LINE.search(m)
            if not got:
                continue
            try:
                use = json.loads(got[1])
            except ValueError:
                continue
            for end, row in use.items():
                for i in range(3):
                    engines[name][i] += row[i]
                    ends[end][i] += row[i]
    return {k: list(v) for k, v in engines.items()}, {k: list(v) for k, v in ends.items()}


def verdict(days, today):
    """(red?, sentence) from {day: GB}; the 30 days ending yesterday."""
    window = {d: g for d, g in days.items() if d >= (date.fromisoformat(today) - timedelta(days=30)).isoformat() and d < today}
    last, total = window.get(max(window)) if window else 0.0, sum(window.values())
    red = last > DAY_ALARM_GB or total > PLAN_ALARM_GB
    return red, "FMP's plan: %.2f GB on the last day, %.1f of %.0f GB in the %d days counted so far%s" % (
        last, total, PLAN_GB, len(window), "; above the alarm line (%.0f GB a day, %.0f GB in 30 days)" % (DAY_ALARM_GB, PLAN_ALARM_GB) if red else "")


def main():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=20)
    s3, logs = boto3.client("s3", region_name="us-east-1", config=cfg), boto3.client("logs", region_name="us-east-1", config=cfg)
    today = datetime.now(timezone.utc).date()
    day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1] else today - timedelta(days=1)
    t0 = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000)

    def read(key, empty):
        try:
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
        except s3.exceptions.NoSuchKey:
            return empty

    groups = [g["logGroupName"] for p in logs.get_paginator("describe_log_groups").paginate(logGroupNamePrefix="/aws/lambda/") for g in p["logGroups"]]

    def messages(group):
        try:
            return group[12:], [e["message"] for p in logs.get_paginator("filter_log_events").paginate(
                logGroupName=group, startTime=t0, endTime=t0 + 86400000, filterPattern='"[fmp-guard] use"') for e in p["events"]]
        except logs.exceptions.ResourceNotFoundException:
            return group[12:], []
    with ThreadPoolExecutor(8) as ex:
        engines, ends = add_up(dict(ex.map(messages, groups)))
    bank = read(BANK_STATE, {}).get("last_run") or {}
    if str(bank.get("finished_at"))[:10] == day.isoformat():
        n = int(bank.get("bytes_received") or 0)
        engines["justhodl-fmp-bank"] = [int(bank.get("calls") or 0), n, n]
    gb = round(sum(v[1] for v in engines.values()) / 1e9, 3)
    s3.put_object(Bucket=BUCKET, Key=ROOT + day.isoformat() + ".json", Body=json.dumps({"day": day.isoformat(), "gb": gb, "engines": engines, "endpoints": ends}).encode(), ContentType="application/json")
    days = read(ROOT + "days.json", {})
    days[day.isoformat()] = gb
    days = {d: g for d, g in days.items() if d >= (today - timedelta(days=400)).isoformat()}
    s3.put_object(Bucket=BUCKET, Key=ROOT + "days.json", Body=json.dumps(days, sort_keys=True).encode(), ContentType="application/json")
    for title, rows in (("engine", engines), ("endpoint", ends)):
        for k, v in sorted(rows.items(), key=lambda x: -x[1][1])[:15]:
            print("%-9s %-48s %7d requests %9.1f MB (%.1f MB unpacked)" % (title, k, v[0], v[1] / 1e6, v[2] / 1e6))
    red, words = verdict(days, today.isoformat())
    print(("::error::" if red else "") + words)
    return 1 if red else 0


if __name__ == "__main__":
    raise SystemExit(main())
