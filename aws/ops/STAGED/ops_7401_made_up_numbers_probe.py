#!/usr/bin/env python3
"""ops 7401 - READ-ONLY: made-up numbers fix (item 3 of the 2026-12-11 engine audit).

A. Which Google Trends routes answer from a GitHub runner (trending RSS, dailytrends, explore + widgetdata with and
   without a session cookie) - status, size, sample.
B. justhodl-google-trends: why its last runs loaded nothing (log lines of the newest runs), settings, schedule.
C. google-trends-agent, ecb-data-daily-updater, ofrapi, justhodl-ultimate-orchestrator, justhodl-news-sentiment:
   settings, Function URL, reserved concurrency, resource policy principals, EventBridge rules, Scheduler schedules,
   event source mappings, 14 days of invocations, newest log lines.
D. outputs: data/google-trends.json, openbb-lambda-data/ecb_data.json, scraped_data/ofr/latest.json heads.
Nothing is written to AWS; nothing is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import http.cookiejar
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7401_made_up_numbers_probe"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/126.0 Safari/537.36")
FNS = ["google-trends-agent", "justhodl-google-trends", "ecb-data-daily-updater", "ofrapi",
       "justhodl-ultimate-orchestrator", "justhodl-news-sentiment"]


def get(opener, url, extra=None):
    h = {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"}
    h.update(extra or {})
    req = urllib.request.Request(url, headers=h)
    t0 = time.time()
    try:
        with opener.open(req, timeout=30) as r:
            b = r.read()
            return r.status, b.decode("utf-8", "replace"), time.time() - t0
    except urllib.error.HTTPError as e:
        return e.code, (e.read() or b"").decode("utf-8", "replace")[:300], time.time() - t0
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, str(e)[:200], time.time() - t0


def strip(t):
    i = t.find("{")
    return t[i:] if i >= 0 else t


def trends_routes(r):
    plain = urllib.request.build_opener()
    s, body, dt = get(plain, "https://trends.google.com/trending/rss?geo=US")
    r.log("RSS trending: %s %d bytes %.1fs" % (s, len(body), dt))
    if s == 200:
        import re
        titles = re.findall(r"<title>(.*?)</title>", body)[1:6]
        traffic = re.findall(r"<ht:approx_traffic>(.*?)</ht:approx_traffic>", body)[:5]
        r.log("   items=%d titles=%s traffic=%s" % (body.count("<item>"), titles, traffic))
        r.log("   tags=%s" % sorted(set(re.findall(r"<(ht:[a-z_]+)>", body)))[:20])
    s, body, dt = get(plain, "https://trends.google.com/trends/api/dailytrends?hl=en-US&tz=360&geo=US&ns=15")
    r.log("dailytrends: %s %d bytes %.1fs head=%s" % (s, len(body), dt, body[:120].replace("\n", " ")))

    for label, use_cookie in (("no cookie", False), ("session cookie", True)):
        jar = http.cookiejar.CookieJar()
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
        if use_cookie:
            s0, _, _ = get(op, "https://trends.google.com/trends/?geo=US")
            r.log("[%s] home: %s cookies=%s" % (label, s0, sorted(c.name for c in jar)))
        for term in ("recession", "bitcoin", "layoffs"):
            req = {"comparisonItem": [{"keyword": term, "geo": "US", "time": "today 3-m"}], "category": 0, "property": ""}
            u = "https://trends.google.com/trends/api/explore?hl=en-US&tz=360&req=" + urllib.parse.quote(json.dumps(req))
            s, body, dt = get(op, u)
            line = "[%s] explore %s: %s %.1fs" % (label, term, s, dt)
            if s == 200:
                try:
                    w = [x for x in json.loads(strip(body))["widgets"] if x.get("id") == "TIMESERIES"][0]
                    u2 = ("https://trends.google.com/trends/api/widgetdata/multiline?hl=en-US&tz=360&req="
                          + urllib.parse.quote(json.dumps(w["request"])) + "&token=" + urllib.parse.quote(w["token"]))
                    s2, b2, dt2 = get(op, u2)
                    line += " | multiline %s %.1fs" % (s2, dt2)
                    if s2 == 200:
                        tl = json.loads(strip(b2))["default"]["timelineData"]
                        line += " n=%d first=%s last=%s" % (len(tl), tl[0].get("formattedTime"),
                                                           [(x.get("formattedTime"), x.get("value")) for x in tl[-3:]])
                except Exception as e:  # noqa: BLE001
                    line += " parse %s %s" % (type(e).__name__, str(e)[:80])
            else:
                line += " body=%s" % body[:100].replace("\n", " ")
            r.log(line)
            time.sleep(3)


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    with report(NAME) as r:
        r.heading("ops 7401 - made-up numbers probe (read-only)")
        r.section("A. Google Trends routes from the runner")
        try:
            trends_routes(r)
        except Exception as e:  # noqa: BLE001
            r.warn("routes failed %s %s" % (type(e).__name__, str(e)[:120]))

        schedules = []
        try:
            for page in sch.get_paginator("list_schedules").paginate():
                for s in page["Schedules"]:
                    schedules.append(s)
        except Exception as e:  # noqa: BLE001
            r.warn("scheduler list failed %s" % type(e).__name__)

        for fn in FNS:
            r.section("C. " + fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                arn = c["FunctionArn"]
                r.log("runtime=%s timeout=%s mem=%s modified=%s state=%s env_keys=%s" % (
                    c.get("Runtime"), c["Timeout"], c["MemorySize"], c["LastModified"][:19], c.get("State"),
                    sorted(((c.get("Environment") or {}).get("Variables") or {}))))
            except Exception as e:  # noqa: BLE001
                r.log("config failed %s" % type(e).__name__)
                continue
            try:
                u = lam.get_function_url_config(FunctionName=fn)
                r.log("function URL %s auth=%s" % (u["FunctionUrl"], u["AuthType"]))
            except lam.exceptions.ResourceNotFoundException:
                r.log("no function URL")
            except Exception as e:  # noqa: BLE001
                r.log("url read failed %s" % type(e).__name__)
            try:
                r.log("reserved concurrency %s" % lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions"))
            except Exception as e:  # noqa: BLE001
                r.log("concurrency read failed %s" % type(e).__name__)
            try:
                pol = json.loads(lam.get_policy(FunctionName=fn)["Policy"])
                for st in pol.get("Statement", []):
                    r.log("policy %s %s src=%s" % (st.get("Sid"), json.dumps(st.get("Principal"))[:80],
                                                   json.dumps(st.get("Condition", {}))[:160]))
            except lam.exceptions.ResourceNotFoundException:
                r.log("no resource policy")
            except Exception as e:  # noqa: BLE001
                r.log("policy read failed %s" % type(e).__name__)
            try:
                names = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
                for n in names:
                    d = ev.describe_rule(Name=n)
                    r.log("rule %s %s %s" % (n, d.get("ScheduleExpression") or "event", d.get("State")))
                if not names:
                    r.log("no EventBridge rule")
            except Exception as e:  # noqa: BLE001
                r.log("rules failed %s" % type(e).__name__)
            hit = [s for s in schedules if fn in (s.get("Target") or {}).get("Arn", "")]
            for s in hit:
                r.log("schedule %s/%s %s" % (s.get("GroupName"), s["Name"], s.get("State")))
            if not hit:
                r.log("no Scheduler schedule (targets listed by ARN only)")
            try:
                m = lam.list_event_source_mappings(FunctionName=fn).get("EventSourceMappings", [])
                r.log("event source mappings %d" % len(m))
            except Exception as e:  # noqa: BLE001
                r.log("esm failed %s" % type(e).__name__)
            try:
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations",
                                             Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=now - timedelta(days=14), EndTime=now, Period=86400, Statistics=["Sum"])
                r.log("invocations 14d %s" % sorted((p["Timestamp"].strftime("%m-%d"), int(p["Sum"])) for p in d["Datapoints"]))
            except Exception as e:  # noqa: BLE001
                r.log("metrics failed %s" % type(e).__name__)
            try:
                st = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=2)
                for s in st.get("logStreams", []):
                    evs = logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=s["logStreamName"],
                                              limit=60, startFromHead=False).get("events", [])
                    r.log("stream %s (%d events)" % (s["logStreamName"][-40:], len(evs)))
                    for e in evs[-40:]:
                        m = e["message"].strip().replace("\n", " ")
                        if m.startswith(("START", "END")):
                            continue
                        r.log("   %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"),
                                            m[:230]))
            except Exception as e:  # noqa: BLE001
                r.log("logs failed %s" % type(e).__name__)

        r.section("D. outputs")
        for b, k in (("justhodl-dashboard-live", "data/google-trends.json"), ("openbb-lambda-data", "ecb_data.json"),
                     ("justhodl-dashboard-live", "scraped_data/ofr/latest.json")):
            try:
                h = s3.head_object(Bucket=b, Key=k)
                r.log("%s/%s %d bytes modified %s" % (b, k, h["ContentLength"], h["LastModified"].isoformat()[:19]))
            except Exception as e:  # noqa: BLE001
                r.log("%s/%s %s" % (b, k, type(e).__name__))
        try:
            c = lam.get_function_configuration(FunctionName="ofrapi")
            ob = ((c.get("Environment") or {}).get("Variables") or {}).get("S3_BUCKET")
            h = s3.head_object(Bucket=ob, Key="scraped_data/ofr/latest.json")
            r.log("ofrapi bucket %s latest.json %d bytes modified %s" % (ob, h["ContentLength"], h["LastModified"].isoformat()[:19]))
        except Exception as e:  # noqa: BLE001
            r.log("ofrapi output read %s" % type(e).__name__)
        r.ok("probe done")


if __name__ == "__main__":
    main()
