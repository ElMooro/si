#!/usr/bin/env python3
"""ops 7200 - READ-ONLY: the documents whose engine runs on time yet the document is not rewritten (ops 7199 found
147), sorted into kinds, and for the MAIN documents among them how the engine's last runs ended.

  A. the live table of engines that do not run every day (engine: longest pause in hours), for the monitor's limits;
  B. the not-rewritten documents by kind: one-time migration receipts / history, state, cache, settings files /
     main documents;
  C. main documents: the engine's runs and failed runs over three days (CloudWatch counts), and from its last run's
     log only fixed labels - the names of exception classes, HTTP status numbers, a timeout, and which of a fixed
     list of words (hold, refused, skipped, unchanged ...) occur.  NO log line is copied: several of these engines
     handle private portfolio figures;
  D. declared outputs that are absent although the engine has a live schedule; documents of switched-off schedules.

Nothing is written; no function is invoked.
"""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7200_freshness_silent_documents"
BUCKET = "justhodl-dashboard-live"
REPORT = "data/_freshness-monitor.json"
WORDS = ("DATA_HOLD", "HOLD", "refus", "skipp", "unchanged", "not written", "no change", "blocked", "withheld", "quarantin",
         "stale", "no data", "empty", "fallback", "rate limit", "denied", "forbidden", "unauthor", "deprecat", "not found")
SLOW = re.compile(r"(history|state|cache|config|snapshot|index|manifest|spec|template|log|inbox|first-seen|map|anchors|"
                  r"prev|cursor|ledger|calibration|releases|layer-choice|inventory|status|overlay|proposals)", re.I)


def load(name):
    spec = importlib.util.spec_from_file_location(name, str(Path(__file__).resolve().parent / f"{name}.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    o = load("ops_7199_freshness_real_or_noise")
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=24)
    s3 = boto3.client("s3", region_name="us-east-1", config=cfg)
    ev = boto3.client("events", region_name="us-east-1", config=cfg)
    sch = boto3.client("scheduler", region_name="us-east-1", config=cfg)
    logs = boto3.client("logs", region_name="us-east-1", config=cfg)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7200 - documents not rewritten although their engine runs (read-only)")
        today = json.loads(s3.get_object(Bucket=BUCKET, Key=REPORT)["Body"].read())
        rows = [x for x in today.get("results") or [] if x.get("status") not in ("FRESH", None)]
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-manifest.json")["Body"].read())
        writers = defaultdict(list)
        for e in manifest.get("engines") or []:
            for k in e.get("keys") or []:
                writers[k].append(e.get("engine") or e.get("name"))

        # live schedules (as ops 7199)
        sched = defaultdict(list)
        rules = []
        for page in ev.get_paginator("list_rules").paginate():
            rules.extend(x for x in page.get("Rules", []) if x.get("ScheduleExpression"))

        def targets(rule):
            try:
                return rule, [o.fn_of(x.get("Arn")) for x in ev.list_targets_by_rule(Rule=rule["Name"]).get("Targets", [])]
            except Exception:
                return rule, []
        with ThreadPoolExecutor(12) as pool:
            for rule, fns in pool.map(targets, rules):
                for fn in fns:
                    if fn:
                        sched[fn].append((rule["ScheduleExpression"], rule.get("State") == "ENABLED"))
        items = []
        for page in sch.get_paginator("list_schedules").paginate():
            items.extend(page.get("Schedules", []))

        def one(item):
            try:
                g = sch.get_schedule(Name=item["Name"], GroupName=item.get("GroupName", "default"))
                return g.get("ScheduleExpression"), g.get("State") == "ENABLED", o.fn_of((g.get("Target") or {}).get("Arn"))
            except Exception:
                return None, False, None
        with ThreadPoolExecutor(12) as pool:
            for expr, on, fn in pool.map(one, items):
                if fn and expr:
                    sched[fn].append((expr, on))
        pause = {}
        for fn, lst in sched.items():
            on = [e for e, enabled in lst if enabled]
            pause[fn] = o.longest_pause(on, now) if on else None

        r.section("A. engines that do not run every day (live): engine=longest pause in hours")
        slow = sorted((fn, p) for fn, p in pause.items() if p is not None and p > 24.5)
        off = sorted(fn for fn, lst in sched.items() if not any(on for _, on in lst))
        r.log(f"{len(slow)} engine(s) pause longer than a day; {len(off)} have every schedule switched off; "
              f"{sum(1 for p in pause.values() if p is not None and p <= 24.5)} run at least daily")
        line = []
        for fn, p in slow:
            line.append(f"{fn}={p:.0f}")
            if len(line) == 9:
                r.log("  LIVE " + " ".join(line))
                line = []
        if line:
            r.log("  LIVE " + " ".join(line))
        r.log("  OFF " + " ".join(off))

        # verdicts (as ops 7199)
        def pick(key):
            cands = [w for w in writers.get(key, []) if w]
            if not cands:
                return None
            stem = re.sub(r"\.json(\.gz)?$", "", key.split("/")[-1]).lower()
            top = key.split("/")[1].lower().replace(".json", "") if "/" in key else key
            named = [c for c in cands if stem in c.lower() or top in c.lower() or c.lower().replace("justhodl-", "") in key.lower()]
            pool_ = named or cands
            with_s = [c for c in pool_ if pause.get(c) is not None]
            return min(with_s, key=lambda c: pause[c]) if with_s else pool_[0]

        over, absent, offdocs = [], [], []
        for x in rows:
            k = x["key"]
            fn = pick(k)
            age = x.get("source_age_h") if x.get("source_age_h") is not None else x.get("artifact_age_h")
            if fn is None or fn not in sched:
                continue
            if not any(on for _, on in sched[fn]):
                offdocs.append((k, fn, age))
            elif pause.get(fn) is None:
                continue
            elif x.get("status") == "MISSING" or age is None:
                absent.append((k, fn))
            elif age > pause[fn] * 1.25 + 3:
                over.append((k, fn, age, x.get("status"), x.get("artifact_age_h")))

        r.section("B. not rewritten although the engine has a live schedule: by kind")
        kinds = defaultdict(list)
        for k, fn, age, st, art in over:
            base = k.split("/")[-1]
            if "migration" in k:
                kinds["one-time migration receipt"].append((k, fn, age))
            elif SLOW.search(base) or SLOW.search("/".join(k.split("/")[1:-1])):
                kinds["history / state / cache / settings file"].append((k, fn, age))
            else:
                kinds["MAIN document"].append((k, fn, age))
        for kind, lst in kinds.items():
            ages = sorted(a for _, _, a in lst)
            r.log(f"{kind}: {len(lst)} | age median {ages[len(ages) // 2]:.0f} h, youngest {ages[0]:.0f} h, oldest {ages[-1]:.0f} h")
        r.kv(**{re.sub(r"[^a-z]+", "_", k.lower()): len(v) for k, v in kinds.items()})
        for kind in ("one-time migration receipt", "history / state / cache / settings file"):
            lst = sorted(kinds.get(kind, []), key=lambda t: -t[2])
            for i in range(0, len(lst), 4):
                r.log("    " + " | ".join(f"{k} ({a / 24:.0f} d) <- {fn.replace('justhodl-', '')}" for k, fn, a in lst[i:i + 4]))

        r.section("C. MAIN documents not rewritten: how the engine's runs ended")
        mains = sorted(kinds.get("MAIN document", []), key=lambda t: -t[2])
        fns = sorted({fn for _, fn, _ in mains})

        def look(fn):
            out = {"inv": None, "err": None, "labels": Counter(), "words": Counter(), "last": None, "dur": None}
            try:
                for metric, key in (("Invocations", "inv"), ("Errors", "err")):
                    d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                 StartTime=now - timedelta(days=3), EndTime=now, Period=86400 * 3, Statistics=["Sum"]).get("Datapoints", [])
                    out[key] = int(sum(p["Sum"] for p in d))
            except Exception as e:
                out["labels"][f"metrics unread {type(e).__name__}"] += 1
            try:
                st = logs.describe_log_streams(logGroupName=f"/aws/lambda/{fn}", orderBy="LastEventTime", descending=True, limit=1).get("logStreams", [])
                if st:
                    ts = st[0].get("lastEventTimestamp")
                    out["last"] = (now - datetime.fromtimestamp(ts / 1000, tz=timezone.utc)).total_seconds() / 3600 if ts else None
                    evs = logs.get_log_events(logGroupName=f"/aws/lambda/{fn}", logStreamName=st[0]["logStreamName"], limit=400, startFromHead=False).get("events", [])
                    for e in evs:
                        m = e.get("message", "")
                        for cls in set(re.findall(r"\b([A-Z][A-Za-z]{2,40}(?:Error|Exception))\b", m)):
                            out["labels"][cls] += 1
                        for code in set(re.findall(r"HTTP(?: Error)?[ :]+(\d{3})\b", m)):
                            out["labels"]["HTTP " + code] += 1
                        if "Task timed out" in m:
                            out["labels"]["TIMEOUT"] += 1
                        if "Traceback" in m:
                            out["labels"]["Traceback"] += 1
                        low = m.lower()
                        for w in WORDS:
                            if w.lower() in low:
                                out["words"][w] += 1
                        d = re.search(r"REPORT RequestId.*?Duration: ([\d.]+) ms", m)
                        if d:
                            out["dur"] = float(d.group(1)) / 1000
            except Exception as e:
                out["labels"][f"log unread {type(e).__name__}"] += 1
            return fn, out
        seen = {}
        with ThreadPoolExecutor(8) as pool:
            for fn, out in pool.map(look, fns):
                seen[fn] = out
        for k, fn, age in mains:
            i = seen.get(fn, {})
            last = "?" if i.get("last") is None else "%.0f h ago" % i["last"]
            dur = "?" if i.get("dur") is None else "%.0f s" % i["dur"]
            r.log(f"  {k} ({age / 24:.0f} d old) <- {fn} [pause {pause[fn]:.0f} h] runs 3d {i.get('inv')} failed {i.get('err')} | "
                  f"last run {last}, {dur} | labels {dict(i.get('labels') or {})} | words {dict((i.get('words') or Counter()).most_common(6))}")
        failing = sorted({fn for _, fn, _ in mains if (seen.get(fn, {}).get("err") or 0) > 0})
        r.log("engines of MAIN documents with failed runs in 3 days: " + (", ".join(failing) or "none"))
        r.kv(main_documents=len(mains), main_engines=len(fns), main_engines_failing=len(failing))

        r.section("D. absent declared outputs (engine has a live schedule) and documents of switched-off schedules")
        for k, fn in sorted(absent):
            r.log(f"  ABSENT {k} <- {fn} [pause {pause[fn]:.0f} h]")
        for k, fn, age in sorted(offdocs):
            r.log("  SCHEDULE OFF %s (%s) <- %s" % (k, "absent" if age is None else "%.0f h old" % age, fn))
        r.ok("read complete")


if __name__ == "__main__":
    main()
