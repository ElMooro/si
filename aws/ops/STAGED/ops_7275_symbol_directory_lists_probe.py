#!/usr/bin/env python3
"""ops 7275 - READ ONLY, re-runnable: the symbol directory (justhodl-symdir) and Massive's ticker lists.

The directory behind the chart's symbol search builds its instruments from five of Massive's lists at every build
(/v3/reference/tickers?market=stocks|otc|indices|crypto|fx&active=true&limit=1000, paged). It does not carry the
stand-in, so the day Massive ends those five fail and the search keeps only what finviz and the TradingView
dictionary name. This op measures what an entry module with the stand-in would hand it instead:

  1. the lists the warehouse keeps (the shelf and the Polygon bank): rows, when written, the fields of a row
  2. for each of the five markets: the stand-in's answer paged to the end as the directory pages it (rows, pages,
     types, exchanges) beside Massive's own first page (the same first tickers? the same fields the directory reads?)
  3. the directory's own schedule, its last builds and what its last build counted per market
Nothing is written. No function is invoked. Massive is asked five times (one page a market), key in the header.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7275_symbol_directory_lists_probe"
BUCKET = "justhodl-dashboard-live"
MARKETS = ("stocks", "otc", "indices", "crypto", "fx")
SECRET = ("cik", "composite_figi", "share_class_figi", "figi", "isin", "cusip", "lei", "sedol")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>"), (re.compile(r"\b\d{12}\b"), "[account]")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731

        def part(title, body):
            r.section(title)
            try:
                body()
            except Exception as e:  # noqa: BLE001
                r.warn("this part could not be finished: %s %s" % (type(e).__name__, clean(str(e))[:200]))

        r.heading("ops 7275 - the symbol directory and Massive's ticker lists (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        def kept():
            for root, who in ((MS.SHELF_ROOT, "shelf"), (MS.BANK_ROOT, "polygon-bank")):
                found = s3.list_objects_v2(Bucket=BUCKET, Prefix=root, Delimiter="/").get("CommonPrefixes", [])
                names = sorted(p["Prefix"][len(root):].strip("/") for p in found)
                say("%s keeps these folders: %s" % (who, [n for n in names if n.startswith("tickers")] or "no ticker list"))
                for n in names:
                    if not n.startswith("tickers"):
                        continue
                    key = "%s%s/latest.json.gz" % (root, n)
                    try:
                        got = s3.get_object(Bucket=BUCKET, Key=key)
                        raw = got["Body"].read()
                        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                        rows = doc if isinstance(doc, list) else (doc.get("results") if isinstance(doc, dict) else None) or []
                        fields = sorted({k for row in rows[:400] if isinstance(row, dict) for k in row})
                        say("    %s/%s: %d rows, written %s UTC (%.1f days ago), %d bytes; fields %s%s" % (
                            who, n, len(rows), got["LastModified"].strftime("%m-%d %H:%M"), (now - got["LastModified"]).total_seconds() / 86400, len(raw),
                            [f for f in fields if f not in SECRET], ("; identifier fields present: %d" % sum(1 for f in fields if f in SECRET))))
                    except Exception as e:  # noqa: BLE001
                        say("    %s/%s: latest could not be read (%s)" % (who, n, type(e).__name__))
            say("the stand-in answers these markets: %s; a list older than %s days is not an answer" % (sorted(MS.LISTS), MS.REFERENCE_STALE_DAYS))
        part("1. the lists the warehouse keeps", kept)

        def beside():
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
            for mkt in MARKETS:
                first = "https://api.polygon.io/v3/reference/tickers?market=%s&active=true&limit=1000" % mkt
                url, pages, rows = first, 0, []
                while url and pages < 80:
                    raw = MS.stand_in(url + "&apiKey=none", now)
                    if raw is None:
                        break
                    d = json.loads(raw)
                    pages += 1
                    rows += d.get("results") or []
                    url = d.get("next_url")
                    label = d.get("stand_in")
                try:
                    with urllib.request.urlopen(urllib.request.Request(first, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                        theirs = json.loads(resp.read())
                    own = theirs.get("results") or []
                    own_note = "%d rows on the first page, more: %s" % (len(own), bool(theirs.get("next_url")))
                except urllib.error.HTTPError as e:
                    own, own_note = [], "HTTP %s" % e.code
                except Exception as e:  # noqa: BLE001
                    own, own_note = [], type(e).__name__
                if not rows:
                    say("%-8s the stand-in has NO answer | Massive's own: %s%s" % (mkt, own_note, ("; types %s" % sorted({str(x.get("type")) for x in own})[:8]) if own else ""))
                    continue
                types, exch = {}, {}
                for x in rows:
                    types[str(x.get("type"))] = types.get(str(x.get("type")), 0) + 1
                    exch[str(x.get("primary_exchange"))] = exch.get(str(x.get("primary_exchange")), 0) + 1
                ours_first = [x.get("ticker") for x in rows[:len(own)]]
                same_first = sum(1 for a, b in zip(ours_first, [x.get("ticker") for x in own]) if a == b)
                by = {x.get("ticker"): x for x in rows}
                read_fields = ("name", "type", "primary_exchange")
                agree = {f: sum(1 for x in own if x.get("ticker") in by and by[x["ticker"]].get(f) == x.get(f)) for f in read_fields}
                on_both = sum(1 for x in own if x.get("ticker") in by)
                say("%-8s the stand-in: %d rows in %d pages (%s); types %s; exchanges %d | Massive's own: %s; of its first page %d are in ours, %d in the same place; the fields the directory reads agree on %s; no name %d" % (
                    mkt, len(rows), pages, json.dumps(label), dict(sorted(types.items(), key=lambda kv: -kv[1])[:6]), len(exch), own_note, on_both, same_first, agree,
                    sum(1 for x in rows if not x.get("name"))))
                say("         a row of ours has fields %s; a row of Massive's %s (identifier fields in Massive's: %d)" % (
                    sorted(k for k in rows[0] if k not in SECRET), sorted(k for k in (own[0] if own else {}) if k not in SECRET), sum(1 for k in (own[0] if own else {}) if k in SECRET)))
        part("2. each market: the stand-in's answer beside Massive's own first page", beside)

        def engine():
            cfg = lam.get_function_configuration(FunctionName="justhodl-symdir")
            say("justhodl-symdir: handler %s, %s MB, %s s, last changed %s, state %s" % (cfg.get("Handler"), cfg.get("MemorySize"), cfg.get("Timeout"), str(cfg.get("LastModified"))[:16], cfg.get("State")))
            try:
                url = lam.get_function_url_config(FunctionName="justhodl-symdir")
                say("    it has a function address of its own (auth %s)" % url.get("AuthType"))
            except Exception as e:  # noqa: BLE001
                say("    no function address of its own (%s)" % type(e).__name__)
            ev = boto3.client("events", region_name="us-east-1")
            arn = cfg["FunctionArn"]
            for rule in ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                d = ev.describe_rule(Name=rule)
                tg = ev.list_targets_by_rule(Rule=rule).get("Targets", [])
                say("    rule %s: %s, %s, input %s" % (rule, d.get("ScheduleExpression"), d.get("State"), [clean(t.get("Input"))[:120] for t in tg if t.get("Arn") == arn]))
            try:
                sch = boto3.client("scheduler", region_name="us-east-1")
                for page in sch.get_paginator("list_schedules").paginate(NamePrefix="justhodl-symdir"):
                    for s in page.get("Schedules", []):
                        d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                        say("    schedule %s: %s, %s, input %s" % (s["Name"], d.get("ScheduleExpression"), d.get("State"), clean((d.get("Target") or {}).get("Input"))[:120]))
            except Exception as e:  # noqa: BLE001
                say("    schedules could not be listed (%s)" % type(e).__name__)
            group = "/aws/lambda/justhodl-symdir"
            since = int((now - timedelta(days=3)).timestamp() * 1000)
            long_runs = []
            for e in logs.filter_log_events(logGroupName=group, filterPattern="REPORT", startTime=since, limit=400).get("events", []):
                m = re.search(r"Duration: ([\d.]+) ms", e["message"])
                if m and float(m.group(1)) > 60000:
                    long_runs.append("%s %.0f s" % (datetime.fromtimestamp(e["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M"), float(m.group(1)) / 1000))
            say("    runs over a minute in three days (the builds): %s" % (long_runs[-8:] or "none seen in the first 400 report lines"))
            for pat in ('"polygon-"', '"instruments"'):
                ev2 = logs.filter_log_events(logGroupName=group, filterPattern=pat, startTime=since, limit=6).get("events", [])
                for e in ev2[-2:]:
                    say("    its log (%s): %s" % (pat, e["message"].strip()[:500]))
            for key in ("data/symdir/build-log.json", "data/symdir/_build.json", "data/symdir/manifest.json"):
                try:
                    got = s3.get_object(Bucket=BUCKET, Key=key)
                    doc = json.loads(got["Body"].read())
                    inst = (doc.get("sources") or {}).get("instruments") if isinstance(doc, dict) else None
                    say("    %s (written %s UTC): version %s, instruments %s, errors %s" % (
                        key, got["LastModified"].strftime("%m-%d %H:%M"), doc.get("version") if isinstance(doc, dict) else None, json.dumps(inst)[:500], sorted((doc.get("errors") or {}))[:8] if isinstance(doc, dict) else None))
                except Exception as e:  # noqa: BLE001
                    say("    %s: not there (%s)" % (key, type(e).__name__))
        part("3. the directory itself", engine)


if __name__ == "__main__":
    main()
