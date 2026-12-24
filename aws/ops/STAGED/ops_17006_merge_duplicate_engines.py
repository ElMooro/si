#!/usr/bin/env python3
"""ops 17006 - engines that do a job another engine does better stop running (Khalid 2026-12-24 01:36 UTC: "I think you should
fold all the weak pages with little data and we should consolidate the system"). The list and the reason for each is in
config/retired-engines.json, switched_off_2026_12_24.
 1. The one reader is moved first: justhodl-market-machine 1.3.0 is put in place, runs once, and shows the S&P 500 footprint.
 2. Each engine's own triggers are backed up and disabled (a rule that starts anything else is left alone), and it leaves its
    fan-out tick. No function, rule, schedule or document is deleted.
 3. The bucket's schedule manifest and fan-out list are changed to match, and the files that no longer refresh get a one year
    limit in the freshness monitor. Backups are private.
Run again to check: it only changes what is still on. Prints the way back for each."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
NAME, B, PRIV = "ops_17006_merge_duplicate_engines", "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
READER, STAMP = "justhodl-market-machine", datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def main():
    import boto3
    from ops_report import report
    lam, ev, sch, s3 = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "events", "scheduler", "s3"))
    engines = json.loads((ROOT / "config/retired-engines.json").read_text(encoding="utf-8"))["switched_off_2026_12_24"]["engines"]
    owned = {e["engine"]: [k for k in e["keys"] if "*" not in k] for e in json.loads((ROOT / "engine-manifest.json").read_text(encoding="utf-8"))["engines"]}
    bad, undo = [], []

    def keep(name, body):
        s3.put_object(Bucket=PRIV, Key="backups/merge-engines-%s/%s" % (STAMP, name), Body=body if isinstance(body, bytes) else json.dumps(body, default=str, indent=1).encode(), ContentType="application/json")

    def change(key, fn):
        raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
        doc = json.loads(raw)
        n = fn(doc)
        if n:
            keep(key.replace("/", "__"), raw)
            s3.put_object(Bucket=B, Key=key, Body=json.dumps(doc, indent=1, ensure_ascii=False).encode(), ContentType="application/json", CacheControl="no-store")
        return n
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:700])
            if not ok:
                bad.append(t)
            return ok
        r.section("1. the reader reads the stronger engine")
        import _lambda_deploy_helpers as H

        def put(fn):
            z = H.build_zip(ROOT / "aws/lambdas" / fn / "source")
            for _ in range(10):
                try:
                    lam.update_function_code(FunctionName=fn, ZipFile=z)
                    break
                except lam.exceptions.ResourceConflictException:
                    time.sleep(15)
            lam.get_waiter("function_updated_v2").wait(FunctionName=fn)
        folder = ROOT / "aws/lambdas" / READER / "source"
        if not check("sp500_footprint" in (folder / "lambda_function.py").read_text(encoding="utf-8"), "main carries market-machine 1.3.0"):
            sys.exit(1)
        put(READER)
        res = lam.invoke(FunctionName=READER, InvocationType="RequestResponse", Payload=b"{}")
        res["Payload"].read()
        doc = json.loads(s3.get_object(Bucket=B, Key="data/market-machine.json")["Body"].read())
        flow = (doc.get("pillars") or {}).get("flow") or {}
        rows = [c for c in flow.get("contributors") or [] if "footprints" in str(c.get("source"))]
        if not check(not res.get("FunctionError") and rows, "market machine ran: flow %s, %s" % (flow.get("score"), json.dumps(rows, ensure_ascii=False))):
            sys.exit(1)
        # the position sizer stops counting an AI debate from July as an idea for today
        put("justhodl-risk-sizer")
        res = lam.invoke(FunctionName="justhodl-risk-sizer", Payload=b'{"validate_only": true}')
        out = res["Payload"].read().decode("utf-8", "replace")
        check(not res.get("FunctionError"), "risk sizer with the two week limit on the debate answers: %s" % out[:200])
        # the leaders and strength desks take fund flows from the issuers' daily figures before the engine of the ended source stops
        for fn, key in (("justhodl-leaders", "data/leaders.json"), ("justhodl-strength", "data/strength.json")):
            put(fn)
            was = s3.head_object(Bucket=B, Key=key)["LastModified"]
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
            end = time.time() + 420
            while time.time() < end and s3.head_object(Bucket=B, Key=key)["LastModified"] == was:
                time.sleep(10)
            raw = s3.get_object(Bucket=B, Key=key)["Body"].read().decode()
            n = raw.count('"source": "etf-universe", "current": true') + raw.count('"source":"etf-universe","current":true')
            check(n > 10, "%s ran again: %d funds with a current flow from the issuers" % (fn, n))
        if bad:
            sys.exit(1)
        r.section("2. the engines")
        schedules = [s for p in sch.get_paginator("list_schedules").paginate() for s in p.get("Schedules", [])]
        fan = json.loads(s3.get_object(Bucket=B, Key="config/fanout-manifest.json")["Body"].read())
        for fn, why in engines.items():
            try:
                arn = lam.get_function_configuration(FunctionName=fn)["FunctionArn"]
            except lam.exceptions.ResourceNotFoundException:
                r.warn("%s: no such function in AWS, nothing starts it" % fn)
                continue
            seen = []
            for rule in [x for p in ev.get_paginator("list_rule_names_by_target").paginate(TargetArn=arn) for x in p["RuleNames"]]:
                d, targets = ev.describe_rule(Name=rule), ev.list_targets_by_rule(Rule=rule)["Targets"]
                if d["State"] == "ENABLED" and len(targets) == 1:
                    keep("rule-%s.json" % rule, {"rule": d, "targets": targets})
                    ev.disable_rule(Name=rule)
                    undo.append("%s: aws events enable-rule --name %s" % (fn, rule))
                seen.append("rule %s %s%s" % (rule, ev.describe_rule(Name=rule)["State"], "" if len(targets) == 1 else ", also starts %d others" % (len(targets) - 1)))
            for s in schedules:
                if (s.get("Target") or {}).get("Arn", "").split(":function:")[-1] != fn:
                    continue
                full = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")
                if full["State"] == "ENABLED":
                    keep("schedule-%s.json" % s["Name"], full)
                    sch.update_schedule(State="DISABLED", **{k: full[k] for k in ("Name", "GroupName", "ScheduleExpression", "Target", "FlexibleTimeWindow", "ScheduleExpressionTimezone", "Description", "StartDate", "EndDate", "KmsKeyArn", "ActionAfterCompletion") if full.get(k) is not None})
                    undo.append("%s: aws scheduler update-schedule --name %s --state ENABLED with the saved settings" % (fn, s["Name"]))
                seen.append("schedule %s %s" % (s["Name"], sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")["State"]))
            ticks = [t for t, v in fan["ticks"].items() if fn in v]
            seen += ["fan-out %s" % t for t in ticks]
            undo += ["%s: put it back in the fan-out tick %s" % (fn, t) for t in ticks]
            check(not any("ENABLED" in x and "others" not in x for x in seen), "%s: %s. Why: %s" % (fn, "; ".join(seen) or "nothing starts it", why))
        r.section("3. the lists")

        def unfan(doc):
            n = 0
            for v in doc["ticks"].values():
                for fn in engines:
                    while fn in v:
                        v.remove(fn)
                        n += 1
            return n

        def unsched(doc):
            n = 0
            for row in doc.get("rules", []) + doc.get("schedules", []):
                t = row.get("targets") or []
                if len(t) == 1 and str(t[0].get("arn", "")).split(":function:")[-1] in engines and row.get("state") != "DISABLED":
                    row["state"] = "DISABLED"
                    n += 1
            return n
        files = sorted(k for fn in engines for k in owned.get(fn, []))

        def limit(doc):
            o, n = doc.setdefault("key_overrides", {}), 0
            for k in files:
                if isinstance(o.get(k), dict):
                    n += o[k].get("max_age_h") != 8760.0
                    o[k]["max_age_h"] = 8760.0
                elif o.get(k) != 8760.0:
                    o[k] = 8760.0
                    n += 1
            return n
        for key, fn in (("config/fanout-manifest.json", unfan), ("config/schedule-manifest.json", unsched), ("data/_freshness-manifest.json", limit)):
            n = change(key, fn)
            check(fn(json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())) == 0, "%s: %d lines changed" % (key, n))
        for u in undo:
            r.log("WAY BACK " + u)
        r.log("Backups: s3://%s/backups/merge-engines-%s/" % (PRIV, STAMP))
        r.kv(engines=len(engines), switched_off_now=len(undo), files_kept=len(files), problems=len(bad))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
