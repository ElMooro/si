#!/usr/bin/env python3
"""ops 7190 - READ-ONLY: the buy desk's own words about its coin lane and its 4-hour lane (its newest runs' log
lines, keys and addresses masked), and the shape of data/katlin.json where the 4-hour reads live.
Nothing is written; no provider is asked; no function is invoked.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7190_buy_desk_log_and_shape"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731
        r.heading("7190 - the buy desk's coin lane and 4-hour lane in its own words (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        group = "/aws/lambda/justhodl-katlin"
        r.section("1. its newest runs' log lines on coins, Polygon, the 4-hour lane, splits")
        streams = logs.describe_log_streams(logGroupName=group, orderBy="LastEventTime", descending=True, limit=3).get("logStreams", [])
        for st in streams[:2]:
            say("stream last written %s" % datetime.fromtimestamp((st.get("lastEventTimestamp") or 0) / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M"))
            token, shown = None, 0
            for _ in range(8):
                kw = dict(logGroupName=group, logStreamName=st["logStreamName"], startFromHead=True, limit=10000)
                if token:
                    kw["nextToken"] = token
                page = logs.get_log_events(**kw)
                for e in page.get("events", []):
                    m = e["message"].strip()
                    if re.search(r"crypto|polygon|sniper|4h|split|DEGRADED|degraded|err:|HTTP|REPORT|Traceback", m, re.I) and shown < 40:
                        shown += 1
                        say("   " + m[:330])
                if page.get("nextForwardToken") == token or not page.get("events"):
                    break
                token = page.get("nextForwardToken")

        r.section("2. the shape of data/katlin.json")
        k = json.loads(s3.get_object(Bucket=BUCKET, Key="data/katlin.json")["Body"].read())
        say("generated %s; session %s; version %s; degraded %s" % (k.get("generated_at"), k.get("session"), k.get("version"), k.get("degraded")))
        for f in ("tiers", "picks", "top_picks", "watch", "universe", "params", "basket"):
            v = k.get(f)
            if isinstance(v, dict):
                say("%s: a table with %d entries: %s" % (f, len(v), {a: (len(b) if isinstance(b, (list, dict)) else b) for a, b in list(v.items())[:14]}))
            elif isinstance(v, list):
                say("%s: a list of %d; first entry's fields: %s" % (f, len(v), sorted(v[0].keys())[:60] if v and isinstance(v[0], dict) else (v[:5])))
        found = []

        def walk(x, path):
            if isinstance(x, dict):
                if isinstance(x.get("sniper"), dict) and x.get("ticker"):
                    found.append((path, x))
                for a, b in x.items():
                    if a != "sniper":
                        walk(b, path + "." + str(a))
            elif isinstance(x, list):
                for b in x:
                    walk(b, path + "[]")
        walk(k, "")
        where, states, classes, tiers = {}, {}, {}, {}
        names = set()
        for path, x in found:
            where[path] = where.get(path, 0) + 1
            if x["ticker"] in names:
                continue
            names.add(x["ticker"])
            s = x["sniper"]
            states[str(s.get("state"))] = states.get(str(s.get("state")), 0) + 1
            classes[str(x.get("asset_class"))] = classes.get(str(x.get("asset_class")), 0) + 1
            tiers[str(x.get("tier"))] = tiers.get(str(x.get("tier")), 0) + 1
        say("rows that carry a 4-hour read: %d names; where they sit: %s" % (len(names), where))
        say("their state: %s; asset class: %s; tier: %s" % (states, classes, tiers))
        for path, x in found[:3]:
            say("   one: %s %s" % (x.get("ticker"), json.dumps(x.get("sniper"))[:330]))
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
