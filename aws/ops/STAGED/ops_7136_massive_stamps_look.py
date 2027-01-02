#!/usr/bin/env python3
"""ops 7136 - how Massive stamps a daily bar of an index, a pair and a coin, and which days of the week it writes.
READ-ONLY: five light requests to Massive; nothing is invoked or written."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7136_massive_stamps_look"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    now = datetime.now(timezone.utc)
    a, b = (now - timedelta(days=24)).date().isoformat(), now.date().isoformat()
    days = "Mon Tue Wed Thu Fri Sat Sun".split()
    with report(NAME) as r:
        r.heading("7136 - Massive's stamps on daily bars (read-only), %s" % now.isoformat(timespec="minutes"))
        for t in ("I:NDX", "I:COMP", "C:EURUSD", "X:BTCUSD", "AAPL"):
            url = "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (t, a, b)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=25) as resp:
                    d = json.loads(resp.read())
            except urllib.error.HTTPError as e:
                r.log("%s: HTTP %s" % (t, e.code))
                time.sleep(12)
                continue
            rows = d.get("results") or []
            stamps = [datetime.fromtimestamp(x["t"] / 1000, timezone.utc) for x in rows]
            r.log(clean("%s: %d bars; hours of the stamp (UTC) %s; weekdays %s; last three %s; fields %s" % (
                t, len(rows), sorted({s.strftime("%H:%M") for s in stamps}), {days[k]: sum(1 for s in stamps if s.weekday() == k) for k in range(7) if any(s.weekday() == k for s in stamps)},
                [s.isoformat(timespec="minutes") for s in stamps[-3:]], sorted(rows[-1]) if rows else None))[:1500])
            time.sleep(1.5)
        r.ok("read")


if __name__ == "__main__":
    main()
