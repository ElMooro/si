"""ops 18502 - READ-ONLY: the engines that own a 30-54 h output and were NOT invoked in 26 h (ops 18501, 11:24 Dec 25) -
what is supposed to start each one, is that trigger on, and when did it last actually run (daily invocation counts, 8 days).

ops 18501 named 20 such engines. Several carry a DAILY cron in their config.json (accum-composite 21:30 UTC,
distribution-composite 22:00, stealth-flow 21:35, theme-cascade-backtest 22:53, forced-selling-bounce 23:56 Mon-Fri,
chart-vision 16:00 Mon-Fri) whose Dec 24 slot fell inside the 26 h window - yet CloudWatch counted 0 invocations.
Their outputs are 32-36 h old (about 01:00 UTC Dec 24 - the hour those functions were redeployed on Dec 24 00:29-00:42,
when the deploy helper's smoke test runs them), so the last write may be the smoke test, not the schedule.
Dec 24 also saw ops 17204 (limits), 17222 (29 unused roles emptied), 17225 (schedules still start - a broad read).

For each engine: Lambda ARN -> EventBridge rules targeting it (state, expression), EventBridge Scheduler schedules
targeting it (state, expression, role), the live _health/cadence-manifest.json entry, and Invocations + Errors per UTC
day for the last 8 days. Three known-good dailies are read the same way as a control. Nothing is written or changed.
"""
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
import concurrent.futures as cf
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
LIVE = "justhodl-dashboard-live"
CADENCE_KEY = "_health/cadence-manifest.json"
DAYS = 8
SUSPECTS = ["accum-composite", "alpha-calibrator", "bagger-engine", "bloomberg-v8", "brain-compiler", "chart-vision",
            "distribution-composite", "fi-census", "forced-selling-bounce", "fundamental-census", "inventory-drawdown",
            "nyfed-dealer-survey", "powell-pivot", "sellside-views", "signal-halflife", "smart-wake", "spx-beaters",
            "stealth-flow", "theme-cascade-backtest", "whales"]
CONTROLS = ["unemployment", "gdelt-sentiment", "history-snapshotter"]
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", str(line))


def daily_expr_fires_daily(expr):
    """True when a cron / rate expression fires at least once every weekday (a daily engine)."""
    e = (expr or "").strip()
    if e.startswith("rate("):
        n, unit = e[5:-1].split()[:2]
        return (unit.startswith("hour") and int(n) <= 24) or (unit.startswith("minute")) or (unit.startswith("day") and int(n) == 1)
    m = re.match(r"cron\(([^)]*)\)", e)
    if not m:
        return False
    f = m.group(1).split()
    if len(f) != 6:
        return False
    dom, mon, dow = f[2], f[3], f[4]
    return mon in ("*",) and dom in ("*", "?") and dow in ("*", "?", "MON-FRI", "MON,TUE,WED,THU,FRI")


def selftest():
    assert daily_expr_fires_daily("cron(30 21 * * ? *)") and daily_expr_fires_daily("cron(56 23 ? * MON-FRI *)")
    assert not daily_expr_fires_daily("cron(0 9 ? * SUN *)") and not daily_expr_fires_daily("cron(0 6 1 * ? *)")
    assert daily_expr_fires_daily("rate(6 hours)") and not daily_expr_fires_daily("rate(7 days)")
    assert "***" in redact("x" + "A1" * 20)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=60, max_pool_connections=32)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    ev = boto3.client("events", region_name=REGION, config=cfg)
    sch = boto3.client("scheduler", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    day0 = now.replace(hour=0, minute=0, second=0, microsecond=0)

    def resolve(short):
        for name in ("justhodl-" + short, short):
            try:
                c = lam.get_function_configuration(FunctionName=name)
                return name, c["FunctionArn"], c
            except Exception:  # noqa: BLE001
                continue
        return None, None, None

    def rules_for(arn):
        out = []
        try:
            names = []
            pg = ev.get_paginator("list_rule_names_by_target")
            for page in pg.paginate(TargetArn=arn):
                names += page.get("RuleNames") or []
            for n in names:
                d = ev.describe_rule(Name=n)
                out.append({"rule": n, "state": d.get("State"), "expr": d.get("ScheduleExpression") or ("event-pattern" if d.get("EventPattern") else "-"),
                            "bus": d.get("EventBusName")})
        except Exception as exc:  # noqa: BLE001
            out.append({"error": type(exc).__name__ + ": " + redact(str(exc))[:120]})
        return out

    def per_day(fn):
        res = {}
        try:
            for metric in ("Invocations", "Errors"):
                resp = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                StartTime=day0 - timedelta(days=DAYS - 1), EndTime=now, Period=86400, Statistics=["Sum"])
                for p in resp.get("Datapoints") or []:
                    res.setdefault(p["Timestamp"].strftime("%m-%d"), {})[metric[0]] = int(p["Sum"])
        except Exception as exc:  # noqa: BLE001
            res["error"] = type(exc).__name__
        return res

    with report("ops_18502_not_invoked_triggers") as r:
        r.heading("ops 18502 - what starts the %d not-invoked owners of stale outputs, is it on, when did it last run (%d days; read-only)" % (len(SUSPECTS), DAYS))

        r.section("0. every EventBridge Scheduler schedule, by target function (one list, read once)")
        sched_by_fn = defaultdict(list)
        try:
            names = []
            pg = sch.get_paginator("list_schedules")
            for page in pg.paginate():
                names += [(s["Name"], s.get("GroupName") or "default", s.get("State")) for s in page.get("Schedules") or []]
            r.log("%d schedules listed" % len(names))

            def get_sched(item):
                n, g, st = item
                try:
                    d = sch.get_schedule(Name=n, GroupName=g)
                    tgt = (d.get("Target") or {})
                    return (tgt.get("Arn") or ""), {"schedule": n, "group": g, "state": d.get("State"), "expr": d.get("ScheduleExpression"),
                                                   "role": (tgt.get("RoleArn") or "").rsplit("/", 1)[-1]}
                except Exception as exc:  # noqa: BLE001
                    return "", {"schedule": n, "error": type(exc).__name__}
            with cf.ThreadPoolExecutor(max_workers=8) as ex:
                for arn, row in ex.map(get_sched, names):
                    sched_by_fn[arn.split(":function:")[-1].split(":")[0] if ":function:" in arn else arn].append(row)
        except Exception as exc:  # noqa: BLE001
            r.warn("scheduler listing failed: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
        cadence = {}
        try:
            cm = json.loads(s3.get_object(Bucket=LIVE, Key=CADENCE_KEY)["Body"].read() or b"{}")
            rows = cm.get("triggers") or cm.get("jobs") or cm.get("engines") or []
            if isinstance(rows, dict):
                rows = [dict(v, _k=k) if isinstance(v, dict) else {"_k": k, "v": v} for k, v in rows.items()]
            for row in rows:
                fn = str(row.get("function") or row.get("fn") or row.get("engine") or row.get("_k") or "")
                cadence.setdefault(fn.replace("justhodl-", ""), []).append(row)
            r.log("%s: %d trigger rows, generated %s" % (CADENCE_KEY, len(rows), cm.get("generated_at") or cm.get("built_at")))
        except Exception as exc:  # noqa: BLE001
            r.warn("%s unreadable: %s" % (CADENCE_KEY, type(exc).__name__))

        findings = {"daily_trigger_on_but_silent": [], "no_trigger": [], "trigger_disabled": [], "weekly_or_monthly": [], "errors": []}

        def examine(short, control=False):
            fn, arn, conf = resolve(short)
            if not fn:
                r.warn("%s: no such function" % short)
                findings["no_trigger"].append(short + " (no function)")
                return
            rules = rules_for(arn)
            scheds = sched_by_fn.get(fn, [])
            days = per_day(fn)
            series = ", ".join("%s %s/%s" % (d, v.get("I", 0), v.get("E", 0)) for d, v in sorted(days.items()) if d != "error") or "no datapoints in %d days" % DAYS
            trig = [("rule", x.get("rule"), x.get("state"), x.get("expr")) for x in rules if "error" not in x] + \
                   [("schedule", x.get("schedule"), x.get("state"), x.get("expr")) for x in scheds if "error" not in x]
            on = [t for t in trig if t[2] == "ENABLED"]
            daily_on = [t for t in on if daily_expr_fires_daily(t[3] or "")]
            last_inv_day = max((d for d, v in days.items() if d != "error" and v.get("I", 0) > 0), default=None)
            tag = "CONTROL " if control else ""
            r.log("%s%s [%s, modified %s]: triggers %s | cadence rows %d | per day I/E: %s" % (
                tag, short, ",".join(conf.get("Architectures") or []), (conf.get("LastModified") or "")[:16],
                json.dumps(trig, default=str)[:500] or "NONE", len(cadence.get(short, [])), series))
            if control:
                return
            if not trig:
                findings["no_trigger"].append(short)
            elif not on:
                findings["trigger_disabled"].append("%s (%s)" % (short, "; ".join("%s %s" % (t[1], t[2]) for t in trig)[:160]))
            elif daily_on and (last_inv_day is None or last_inv_day < (now - timedelta(days=1)).strftime("%m-%d")):
                findings["daily_trigger_on_but_silent"].append("%s (%s, last invoked %s)" % (short, "; ".join("%s %s" % (t[1], t[3]) for t in daily_on)[:160], last_inv_day))
            elif not daily_on:
                findings["weekly_or_monthly"].append("%s (%s)" % (short, "; ".join(str(t[3]) for t in on)[:100]))
            if any(v.get("E", 0) for v in days.values() if isinstance(v, dict)):
                findings["errors"].append(short)

        r.section("A. the %d suspects" % len(SUSPECTS))
        for s_ in SUSPECTS:
            examine(s_)
        r.section("B. controls (dailies known to run)")
        for s_ in CONTROLS:
            examine(s_, control=True)

        r.section("C. reading")
        for k, v in findings.items():
            r.log("%s (%d): %s" % (k, len(v), "; ".join(v) or "-"))
        r.kv(**{"n_" + k: str(len(v)) for k, v in findings.items()}, silent_dailies=";".join(findings["daily_trigger_on_but_silent"])[:900],
             no_trigger=";".join(findings["no_trigger"])[:400], disabled=";".join(findings["trigger_disabled"])[:400])
        if findings["daily_trigger_on_but_silent"]:
            r.warn("%d engine(s) have an ENABLED daily trigger and were not invoked on its last slot: %s - EventBridge did not start them, or the "
                   "trigger's role / permission no longer lets it (Dec 24: ops 17222 emptied 29 roles, 17204 set limits). Khalid's / a build session's call; nothing changed here." % (
                       len(findings["daily_trigger_on_but_silent"]), "; ".join(findings["daily_trigger_on_but_silent"])))
        if findings["no_trigger"]:
            r.log("%d engine(s) have no rule and no schedule - run by a chain / coordinator event, by hand, or retired in place: %s" % (len(findings["no_trigger"]), ", ".join(findings["no_trigger"])))
        if findings["trigger_disabled"]:
            retired = set()
            try:
                rj = json.loads((ROOT / "config" / "retired-engines.json").read_text(encoding="utf-8"))
                retired = {str(x).replace("justhodl-", "") for v in rj.values() if isinstance(v, list) for x in v}
            except Exception as exc:  # noqa: BLE001
                r.warn("config/retired-engines.json unreadable: %s" % type(exc).__name__)
            names = [x.split(" (")[0] for x in findings["trigger_disabled"]]
            in_retired = [n for n in names if n in retired]
            r.log("%d engine(s) have only DISABLED triggers: %s | of these %d are in config/retired-engines.json (switched off on purpose): %s" % (
                len(names), "; ".join(findings["trigger_disabled"]), len(in_retired), ", ".join(in_retired)))
            not_retired = [n for n in names if n not in retired]
            if not_retired:
                r.warn("disabled but NOT in retired-engines.json: %s - a hold or an operator switched them off without a record" % ", ".join(not_retired))
            else:
                r.log("every disabled one is a retired engine; their daily 1-invocation rows are the fleet redeploys' smoke tests (the deploy helper invokes each function once), which is what kept their outputs looking fresh")
        r.ok("read %d suspects + %d controls; silent dailies %d, no trigger %d, disabled %d, weekly/monthly %d" % (
            len(SUSPECTS), len(CONTROLS), len(findings["daily_trigger_on_but_silent"]), len(findings["no_trigger"]), len(findings["trigger_disabled"]), len(findings["weekly_or_monthly"])))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
