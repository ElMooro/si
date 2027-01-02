"""justhodl-spend-governor - enforces the monthly AWS spend cap.  Model: governor_core.py; levers: governor_levers.py.

Triggers
  * EventBridge Scheduler justhodl-spend-governor-tick  cron(7 * * * ? *)        {"action": "tick"}
  * SNS justhodl-spend-governor  <- AWS Budget JustHodl-Monthly-Hard-Cap-600 alerts  -> tick
  * direct invoke from ops: {"action": "status" | "plan" | "force" | "restore" | "selftest" | "fuse_check"
                             | "cadence_check" | "cadence_restore" | "caps" | "release_cap" | "cap_selftest"}

v1.8.0 (Khalid, 2026-12-24: "make sure ... no anomaly would ever drive my monthly spending above the $600 max"): the hour the
bill cannot see.  Every tick prices what the live bucket's access log shows since the last look (s3_live.py) and holds an engine
in a write loop; spend that is metered but not billed yet counts toward the month; the log-ingestion alarm holds the engine that
floods the logs; the hourly meter asks only for engines that ran (checked against the account total), so it costs less.

v1.4.0 (Khalid, 2026-10-20: "detect anomalies and fix them automatically"): every metered window each engine is
compared with its own 14-day baseline (invocations and cost per normal day, plus error share).  Two anomalous windows
in a row (or one window >= $5) hold it at concurrency 0 for 6 h under stage ANOM, with an e-mail; it is released
automatically after the cooldown; the third hold in a month becomes a CAP hold (manual release only).

v1.3.0 (Khalid, 2026-10-20: "any engine or events that cause $50 in a month shuts down automatically and inform me
and won't turn on again unless I manually turn it on"): every tick meters each function's month-to-date Lambda cost
from CloudWatch (Duration x memory + requests, list prices); a function at or past its cap ($50, per-function
overrides in control.json "engine_caps") is held at concurrency 0 under ledger stage CAP, which NO automatic path
lifts (not the 1st of the month, not a cap raise, not {"action":"restore"}); only an operator's
{"action":"release_cap","function":F,"confirm":F,"reason":"..."} does, and the cap then counts from zero again.

v1.2.0 (Khalid, 2026-10-20, after the $2,800 October bill): cap $600; diffuse-storm fuse (a storm spread over many
functions, none hot enough for the single-function fuse); daily cadence sentinel (every engine at most once per 24 h,
anything faster is retimed and recorded); daily S3 egress alert.

Private state (reserved concurrency 1 = single writer):
  s3://$STATE_BUCKET/spend-governor/state.json    stage, ledger of every change with its BEFORE value
  s3://$STATE_BUCKET/spend-governor/control.json  mode (monitor|enforce), per-month cap overrides, exempt list
  s3://$STATE_BUCKET/spend-governor/events/       immutable record of every escalation / restore / fuse trip

Operator levers (all reversible): raise the AWS Budget amount (the governor releases on its next tick), or invoke
{"action": "restore", "suppress_hours": N}.  Exempt a function permanently via control.json exempt_functions.
"""
import concurrent.futures as cf
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

import cadence_sentinel as cs
import governor_core as core
import governor_levers as lv
import s3_live as sl
import storage_fuse as sf
import storage_writers as sw

REGION = os.environ.get("AWS_REGION", "us-east-1")
ACCOUNT = os.environ.get("ACCOUNT_ID", "857687956942")
SELF = os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "justhodl-spend-governor")
BUDGET_NAME = os.environ.get("BUDGET_NAME", "JustHodl-Monthly-Hard-Cap-600")
STATE_BUCKET = os.environ.get("STATE_BUCKET", "justhodl-ops-private-857687956942")
PREFIX = "spend-governor/"
ALERT_TOPIC = os.environ.get("ALERT_TOPIC_ARN", "arn:aws:sns:us-east-1:857687956942:justhodl-fleet-alerts")
METRIC_NS = "JustHodl/SpendGovernor"
CE_INTERVAL_H = float(os.environ.get("CE_INTERVAL_H", "6"))
GUARD_ALARMS = ("justhodl-guard-lambda-invocations-1h", "justhodl-guard-lambda-concurrency",
                "justhodl-guard-lambda-recursion-dropped-account")
CANARY_PREFIX = "justhodl-spend-governor-canary"
LIVE_BUCKET = os.environ.get("LIVE_BUCKET", "justhodl-dashboard-live")   # v1.5.0 storage fuse watches this bucket
# v1.1.0: CloudWatch alarms that mean "the fleet has been far above normal for 15 minutes" (thresholds
# calibrated by ops 6534 from Sep 15 - Oct 11 vs the Oct 12-16 storm).  Their ALARM notification reaches this
# function through SNS justhodl-spend-governor and runs the fast fuse.  The older GUARD_ALARMS fire on short
# legitimate bursts too (2026-10-10 16:33, a 4-minute fan-out), so they only speed up the hourly fuse.
RUNAWAY_ALARMS = ("justhodl-runaway-concurrency", "justhodl-runaway-invocations", "justhodl-runaway-duration",
                  "justhodl-event-breaker-open", "justhodl-s3-live-bucket-size")
LOGS_ALARM = "justhodl-logs-ingestion-2gb-hour"       # v1.8.0: also wired to this function; it holds the engine that floods the logs
FAST_FUSE_MIN_GAP_S = 300
GOV_TOPIC_SUFFIX = ":justhodl-spend-governor"
DEFAULT_CONTROL = {
    "mode": "monitor",
    "exempt_functions": ["justhodl-guardrail-notify", "justhodl-supabase-keepalive", "justhodl-dr-snapshot"],
    "exempt_prefixes": [],
    "brake_always": ["justhodl-ai", "justhodl-student-rsi", "justhodl-factory-grader"],
    "cap_overrides": {},
    "thresholds": {},
    "fuse_interval_h": 2,          # v1.2.0: was 6 - a diffuse storm with no guard alarm is now seen within 2 h
    "cadence_enforce": True,       # v1.2.0: retime any trigger faster than daily (False = report only)
    "cadence_exempt": [],          # "rule:<name>" / "sched:<name>" allowed to run more than once a day
    "cadence_max_fix": 50,
}
CADENCE_SELF = "sched:justhodl-spend-governor-tick"
# standard (not adaptive) retries: adaptive mode rate-limits the CLIENT after throttles, and one expected
# throttle (the canary probe) or an API burst must never slow every later call in a warm container
BOTO_CFG = Config(retries={"max_attempts": 10, "mode": "standard"}, connect_timeout=10, read_timeout=60)
PROBE_CFG = Config(retries={"max_attempts": 1}, connect_timeout=10, read_timeout=30)  # a throttle is the expected answer
_clients = {}


def client(name):
    """'lambda-probe' is a no-retry Lambda client for calls whose expected answer is a throttle."""
    if name not in _clients:
        if name == "lambda-probe":
            _clients[name] = boto3.client("lambda", region_name=REGION, config=PROBE_CFG)
        else:
            _clients[name] = boto3.client(name, region_name=REGION, config=BOTO_CFG)
    return _clients[name]


def now_utc():
    return datetime.now(timezone.utc)


class Ctx:
    def __init__(self, control, ledger, context):
        self.control, self.ledger, self.context = control, ledger, context
        self.cache, self.logs = {}, []

    def c(self, name):
        return client(name)

    def exempt(self, fn):
        return core.is_exempt(fn, self.control, SELF)

    def log(self, msg):
        self.logs.append(msg)
        print("[governor] " + msg)

    def time_left(self):
        return self.context.get_remaining_time_in_millis() / 1000.0 if self.context else 900.0


# ------------------------------------------------------------------ storage --
def s3_get_json(key, default):
    try:
        return json.loads(client("s3").get_object(Bucket=STATE_BUCKET, Key=PREFIX + key)["Body"].read())
    except ClientError as e:
        if lv.err_code(e) in ("NoSuchKey", "404", "NotFound"):
            return default
        raise


def s3_put_json(key, obj):
    client("s3").put_object(Bucket=STATE_BUCKET, Key=PREFIX + key, ContentType="application/json",
                            ServerSideEncryption="AES256",
                            Body=json.dumps(obj, default=str, indent=1, sort_keys=True).encode())


def load_control():
    c = dict(DEFAULT_CONTROL)
    c.update(s3_get_json("control.json", {}) or {})
    return c


def new_state(now):
    return {"version": core.VERSION, "month": core.month_key(now), "stage": "NORMAL", "stage_since": now.isoformat(),
            "cap_at_stage": None, "ledger": {}, "released": [], "ce": {}, "alerts": {}, "suppress_until": None,
            "observations": [], "fuse": {}}


def record_event(kind, body, now):
    """One immutable record per event: events/<YYYYMMDDTHHMMSS.ffffffZ>-<kind>.json.  v1.4.2: microsecond stamp - with
    a one-second stamp two holds issued in the same second (ops 6563, 20:55:54) overwrote each other."""
    s3_put_json("events/%sZ-%s.json" % (now.strftime("%Y%m%dT%H%M%S.%f"), kind), dict(body, kind=kind, at=now.isoformat()))


def notify(subject, lines, mode):
    tag = "" if mode == "enforce" else "[monitor] "
    try:
        client("sns").publish(TopicArn=ALERT_TOPIC, Subject=(tag + subject)[:99],
                              Message="\n".join(lines)[:60000])
    except Exception as e:  # noqa: BLE001 - alerting must never break enforcement
        print("[governor] notify failed: %s" % lv.err_code(e))


def put_metrics(mtd, stage):
    try:
        client("cloudwatch").put_metric_data(Namespace=METRIC_NS, MetricData=[
            {"MetricName": "Heartbeat", "Value": 1, "Unit": "Count"},
            {"MetricName": "MonthToDateUSD", "Value": float(mtd or 0), "Unit": "None"},
            {"MetricName": "StageLevel", "Value": core.LEVEL.get(stage, 0), "Unit": "None"}])
    except Exception as e:  # noqa: BLE001
        print("[governor] metrics failed: %s" % lv.err_code(e))


# -------------------------------------------------------------- spend data --
def read_budget():
    b = client("budgets").describe_budget(AccountId=ACCOUNT, BudgetName=BUDGET_NAME)["Budget"]
    cs = b.get("CalculatedSpend") or {}
    act = float(cs["ActualSpend"]["Amount"]) if cs.get("ActualSpend") else None
    fc = float(cs["ForecastedSpend"]["Amount"]) if cs.get("ForecastedSpend") else None
    return float(b["BudgetLimit"]["Amount"]), act, fc


def month_to_date(ctx, b_actual, ce, now, baseline, cfg, metered=None):
    """MTD = max(Budget ActualSpend, Cost Explorer month-to-date) - except that a budget actual which cannot belong to
    this month (v1.5.3: the period has not rolled over yet, issue #131) is ignored and reported in sources."""
    ce_mtd = ce.get("mtd") if ce.get("month") == core.month_key(now) else None
    sources = {"budget_actual": b_actual, "ce_mtd": ce_mtd}
    if core.budget_actual_is_last_months(b_actual, ce_mtd, now, baseline, cfg):
        sources["budget_actual_ignored"] = "budget period not rolled over yet (last month's figure)"
        if ctx is not None:
            ctx.log("budget actual $%.2f ignored on day %d: last month's figure (Cost Explorer MTD %s)" % (
                b_actual, now.day, ce_mtd))
        b_actual = None
    mtd = max([v for v in (b_actual, ce_mtd) if v is not None] or [0.0])
    if metered:                                        # v1.8.0: what this hour's meters already saw and the bill has not
        extra, by_day = core.unbilled_extra(ce.get("daily") or {}, metered, now)
        if extra:
            sources["not_billed_yet"] = by_day
            mtd = max(mtd, float(ce_mtd or 0.0) + extra)
    return mtd, sources


def _ce_pages(**kw):
    token = None
    while True:
        if token:
            kw["NextPageToken"] = token
        r = client("ce").get_cost_and_usage(**kw)
        yield r
        token = r.get("NextPageToken")
        if not token:
            return


def refresh_ce(state, now, force=False):
    """Cost Explorer costs $0.01 a request: daily totals every CE_INTERVAL_H, usage types once a day."""
    ce = state.setdefault("ce", {})
    last = ce.get("at")
    if force or not last or ce.get("month") != core.month_key(now) or \
            (now - core.as_utc(last)).total_seconds() >= CE_INTERVAL_H * 3600:
        start = min(core.month_start(now).date(), (now - timedelta(days=16)).date())
        daily = {}
        for r in _ce_pages(TimePeriod={"Start": start.isoformat(), "End": (now + timedelta(days=1)).date().isoformat()},
                           Granularity="DAILY", Metrics=["UnblendedCost"]):
            for t in r["ResultsByTime"]:
                daily[t["TimePeriod"]["Start"]] = round(float(t["Total"]["UnblendedCost"]["Amount"]), 4)
        ms = core.month_start(now).date().isoformat()
        ce.update({"at": now.isoformat(), "month": core.month_key(now), "daily": daily,
                   "mtd": round(sum(v for d, v in daily.items() if d >= ms), 4)})
    if force or ce.get("usage_day") != now.date().isoformat():
        usage = {}
        for r in _ce_pages(TimePeriod={"Start": (now - timedelta(days=8)).date().isoformat(), "End": now.date().isoformat()},
                           Granularity="DAILY", Metrics=["UnblendedCost"],
                           GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]):
            for t in r["ResultsByTime"]:
                day = usage.setdefault(t["TimePeriod"]["Start"], {})
                for g in t.get("Groups", []):
                    v = float(g["Metrics"]["UnblendedCost"]["Amount"])
                    if v and any(p in g["Keys"][0].lower() for p in core.PERSISTENT_USAGE_PATTERNS):
                        day[g["Keys"][0]] = round(v, 5)
        ce.update({"usage_day": now.date().isoformat(), "persistent_by_day": usage})
    return ce


def lambda_costs(ctx, hours):
    """USD/day per function implied by the last `hours` of CloudWatch Duration/Invocations (~$0.02 a call)."""
    fns = lv.list_functions(ctx)
    end = now_utc().replace(second=0, microsecond=0)
    start = end - timedelta(hours=hours)
    period = int(hours * 3600)
    queries = []
    for i, f in enumerate(fns):
        for tag, metric in (("d", "Duration"), ("n", "Invocations")):
            queries.append({"Id": "%s%d" % (tag, i), "ReturnData": True, "MetricStat": {
                "Metric": {"Namespace": "AWS/Lambda", "MetricName": metric,
                           "Dimensions": [{"Name": "FunctionName", "Value": f["name"]}]},
                "Period": period, "Stat": "Sum"}})
    vals = {}
    for i in range(0, len(queries), 500):
        token = None
        while True:
            kw = {"MetricDataQueries": queries[i:i + 500], "StartTime": start, "EndTime": end}
            if token:
                kw["NextToken"] = token
            r = client("cloudwatch").get_metric_data(**kw)
            for res in r["MetricDataResults"]:
                vals[res["Id"]] = vals.get(res["Id"], 0.0) + sum(res.get("Values") or [])
            token = r.get("NextToken")
            if not token:
                break
    return {f["name"]: core.lambda_cost_per_day(vals.get("d%d" % i, 0.0), vals.get("n%d" % i, 0.0),
                                                f["mem"], f["arch"], hours)
            for i, f in enumerate(fns)}


# ----------------------------------------------------------------- actions --
def pause_order():
    return json.loads((Path(__file__).resolve().parent / "pause_order.json").read_text())


def discover_stage(ctx, stage, cfg, include_lambda=True, step=3):
    """What a stage holds.  BRAKE (v1.9.0): the engines of the first `step` groups of pause_order.json."""
    entries = []
    if include_lambda:
        names = [f["name"] for f in lv.list_functions(ctx)]
        if stage != "FREEZE":
            names = core.pause_targets(names, {n for n in names if ctx.exempt(n)}, pause_order(), step, ctx.control.get("brake_always") or [])
            ctx.log("pause step %d of 3: %d engines" % (step, len(names)))
    else:
        names = []
    if names:
        entries += lv.lambda_discover(ctx, stage, names)
    for name, (disc, _, _, _) in lv.LEVERS.items():
        try:
            entries += disc(ctx, stage)
        except Exception as e:  # noqa: BLE001 - one service must never block the others
            ctx.log("lever %s discover failed: %s" % (name, lv.err_code(e)))
    return entries


def apply_entries(ctx, entries, enforce, now):
    if not enforce:
        for e in entries:
            e["status"] = "planned"
        return {"planned": len(entries)}

    def do(e):
        if ctx.time_left() < 45:
            e["status"] = "deferred"
            return e
        try:
            lv.apply_fn(e["lever"])(ctx, e)
            e.update(status="applied", applied_at=now.isoformat())
            e.pop("error", None)
            e.pop("error_msg", None)
        except Exception as ex:  # noqa: BLE001
            e.update(status="failed", error=lv.err_code(ex), error_msg=lv.err_msg(ex), failed_at=now.isoformat())
        return e

    fast = [e for e in entries if e["lever"] in ("lambda", "esm")]
    slow = [e for e in entries if e["lever"] not in ("lambda", "esm")]
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        done = list(ex.map(do, fast))
    done += [do(e) for e in slow]
    counts = {}
    for e in done:
        counts[e["status"]] = counts.get(e["status"], 0) + 1
        if e["status"] in ("applied", "failed"):
            ctx.ledger[e["key"]] = e
    return counts


def enforce_drift(ctx, stage, now):
    """Re-apply ledger entries something undid (RDS auto-start, a reset concurrency) and retry failures."""
    todo = []
    for e in list(ctx.ledger.values()):
        if e.get("stage") not in ("BRAKE", "FREEZE", "FUSE", "CAP", "ANOM") or e.get("restorable") is False:
            continue
        if core.LEVEL.get(e.get("stage"), 2) > core.LEVEL.get(stage, 0) and e.get("stage") not in ("FUSE", "CAP", "ANOM"):
            continue
        if e["lever"] == "lambda" and ctx.exempt(e["id"]):
            continue
        todo.append(e)

    def needs_redo(e):
        if ctx.time_left() < 60:
            return None
        try:
            if e.get("status") == "failed":
                return e
            if e["lever"] == "lambda":
                cur = lv.reserved_of(ctx, e["id"])
                if cur == 0:
                    return None
                # Someone set this function's concurrency during the hold (an ops script, another lane).
                # The hold wins now; their value becomes what the 1st-of-month restore puts back.
                e["before"] = {"reserved": cur}
                e["drift_seen_at"] = now.isoformat()
                return e
            check = lv.is_applied_fn(e["lever"])
            return e if (check and not check(ctx, e)) else None
        except Exception as ex:  # noqa: BLE001
            if lv.err_code(ex) in ("ResourceNotFoundException", "ValidationException"):
                e["status"] = "gone"
            return None

    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        redo = [e for e in ex.map(needs_redo, todo) if e is not None]
    out = apply_entries(ctx, redo, True, now) if redo else {}
    for e in redo:
        if e["status"] == "applied":
            e["status"] = "reapplied"
    return out


def restore_entries(ctx, predicate, now):
    order = {name: i for i, name in enumerate(lv.RESTORE_ORDER)}
    picked = sorted((e for e in ctx.ledger.values() if predicate(e)), key=lambda e: order.get(e["lever"], 99))

    def undo(e):
        if e.get("restorable") is False or e.get("status") == "gone":
            e["status"] = "released"
            return e
        try:
            e["status"] = lv.restore_fn(e["lever"])(ctx, e)
            e["restored_at"] = now.isoformat()
        except Exception as ex:  # noqa: BLE001
            if lv.err_code(ex) in ("ResourceNotFoundException",):
                e["status"] = "skipped_gone"
            else:
                e.update(status="restore_failed", error=lv.err_code(ex), error_msg=lv.err_msg(ex))
        return e

    lam = [e for e in picked if e["lever"] == "lambda"]
    rest = [e for e in picked if e["lever"] != "lambda"]
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        done = list(ex.map(undo, lam))
    done += [undo(e) for e in rest]
    counts = {}
    for e in done:
        counts[e["status"]] = counts.get(e["status"], 0) + 1
        if e["status"] != "restore_failed":
            ctx.ledger.pop(e["key"], None)
    return counts, done


def recent_invocations(ctx, names, minutes=20):
    """Invocation count per function over the last `minutes` - a burst that already ended is not a runaway."""
    end = now_utc().replace(second=0, microsecond=0)
    q = [{"Id": "i%d" % i, "ReturnData": True, "MetricStat": {
        "Metric": {"Namespace": "AWS/Lambda", "MetricName": "Invocations",
                   "Dimensions": [{"Name": "FunctionName", "Value": fn}]},
        "Period": minutes * 60, "Stat": "Sum"}} for i, fn in enumerate(names)]
    vals = {}
    for i in range(0, len(q), 500):
        r = client("cloudwatch").get_metric_data(MetricDataQueries=q[i:i + 500],
                                                 StartTime=end - timedelta(minutes=minutes), EndTime=end)
        for res in r["MetricDataResults"]:
            vals[res["Id"]] = sum(res.get("Values") or [])
    return {fn: vals.get("i%d" % i, 0.0) for i, fn in enumerate(names)}


def check_fuse(ctx, state, cfg, baseline, now, enforce, force=False, costs=None):
    """Runaway fuse: independent of the monthly cap, throttles single functions burning far above normal.

    Two strikes (v1.0.1): a function must be hot (>= runaway_fn_usd_day over the LAST HOUR, still invoking
    in the last 20 minutes, fleet far above normal) at two consecutive checks 0.8-3 h apart.  A legitimate
    batch spike or a storm that already ended never trips it; a real runaway is held within ~2 hours."""
    fz = state.setdefault("fuse", {})
    alarms = {}
    try:
        for a in client("cloudwatch").describe_alarms(AlarmNames=list(GUARD_ALARMS)).get("MetricAlarms", []):
            alarms[a["AlarmName"]] = a["StateValue"]
    except Exception as e:  # noqa: BLE001
        ctx.log("guard alarms unreadable: %s" % lv.err_code(e))
    firing = sorted(n for n, s in alarms.items() if s == "ALARM")
    last = fz.get("checked_at")
    age_h = (now - core.as_utc(last)).total_seconds() / 3600.0 if last else 1e9
    interval = float(ctx.control.get("fuse_interval_h") or 6)
    suspects = fz.get("suspects") or {}
    if costs is not None:                      # v1.3.0: the meter already read this hour - no extra metric cost
        interval = min(interval, 1.0)
    if not (force or ((firing or suspects) and age_h >= 0.8) or age_h >= interval):
        return {"checked": False, "firing": firing, "suspects": sorted(suspects)}
    if costs is None:
        costs = lambda_costs(ctx, 1)
    else:
        costs = {f["name"]: float(costs.get(f["name"], 0.0)) for f in lv.list_functions(ctx)}
    exempt = {n for n in costs if ctx.exempt(n)}
    hot = core.runaway_functions(costs, baseline, exempt, cfg)
    diffuse = [] if hot else core.diffuse_targets(costs, baseline, exempt, cfg)   # v1.2.0: many-function storm
    hot = hot or diffuse
    if hot:
        active = recent_invocations(ctx, hot)
        hot = [fn for fn in hot if active.get(fn, 0) > 0]
    # strike two only counts against a strike one 0.8-3 h old
    confirmed = [fn for fn in hot if fn in suspects
                 and 0.8 <= (now - core.as_utc(suspects[fn])).total_seconds() / 3600.0 <= 3.0]
    fz["suspects"] = {fn: (suspects[fn] if fn in suspects and fn not in confirmed and
                           (now - core.as_utc(suspects[fn])).total_seconds() / 3600.0 <= 3.0 else now.isoformat())
                      for fn in hot if fn not in confirmed}
    top = sorted(costs.items(), key=lambda kv: -kv[1])[:8]
    fz.update({"checked_at": now.isoformat(), "firing": firing, "fleet_usd_day": round(sum(costs.values()), 2),
               "top": [(k, round(v, 2)) for k, v in top], "diffuse": bool(diffuse)})
    run = confirmed
    new = [fn for fn in run if ("lambda:" + fn) not in ctx.ledger]
    if not enforce:
        seen = fz.get("monitor_notified") or {}
        if seen.get("day") == now.date().isoformat() and set(new) <= set(seen.get("fns") or []):
            return {"checked": True, "firing": firing, "runaway": run, "new": new, "notified": False}
        fz["monitor_notified"] = {"day": now.date().isoformat(), "fns": sorted(set(new) | set(seen.get("fns") or []))}
    if not new:
        return {"checked": True, "firing": firing, "runaway": run, "new": [], "suspects": sorted(fz["suspects"])}
    entries = lv.lambda_discover(ctx, "FUSE", new)
    counts = apply_entries(ctx, entries, enforce, now)
    lines = ["Runaway fuse %s %d function(s) burning far above normal%s:" % (
        "throttled" if enforce else "would throttle", len(new), " (diffuse storm: fleet-level trip)" if diffuse else "")]
    lines += ["  %s  ~$%.0f/day" % (fn, costs[fn]) for fn in new]
    lines += ["Fleet Lambda rate ~$%.0f/day vs normal ~$%.0f/day. Guard alarms: %s" % (sum(costs.values()), baseline, ", ".join(firing) or "none"),
              "Reversal: invoke justhodl-spend-governor {\"action\":\"restore\",\"include_fuse\":true} after the cause is fixed."]
    notify("JustHodl runaway fuse: %s" % ", ".join(new[:3]), lines, "enforce" if enforce else "monitor")
    record_event("fuse", {"functions": new, "costs": {fn: costs[fn] for fn in new}, "counts": counts, "enforce": enforce,
                          "diffuse": bool(diffuse)}, now)
    return {"checked": True, "firing": firing, "runaway": run, "new": new, "counts": counts}


def sns_alarm(event):
    """The CloudWatch alarm notification inside an SNS record, or None (AWS Budgets sends plain text)."""
    try:
        msg = json.loads(event["Records"][0]["Sns"].get("Message") or "")
    except (KeyError, IndexError, TypeError, ValueError):
        return None
    return msg if isinstance(msg, dict) and msg.get("AlarmName") else None


def lambda_cost_buckets(ctx, names, minutes=15, period=300, lag_min=2):
    """USD/day per function for each `period` bucket of the last `minutes` (ending lag_min ago: Lambda metrics
    land 1-3 minutes late, and a half-filled newest bucket must not hide a runaway).  Missing bucket = 0."""
    fns = {f["name"]: f for f in lv.list_functions(ctx)}
    end = now_utc().replace(second=0, microsecond=0) - timedelta(minutes=lag_min)
    start = end - timedelta(minutes=minutes)
    q = []
    for i, fn in enumerate(names):
        for tag, metric in (("d", "Duration"), ("n", "Invocations")):
            q.append({"Id": "%s%d" % (tag, i), "ReturnData": True, "MetricStat": {
                "Metric": {"Namespace": "AWS/Lambda", "MetricName": metric,
                           "Dimensions": [{"Name": "FunctionName", "Value": fn}]},
                "Period": period, "Stat": "Sum"}})
    raw = {}
    for i in range(0, len(q), 500):
        r = client("cloudwatch").get_metric_data(MetricDataQueries=q[i:i + 500], StartTime=start, EndTime=end)
        for res in r["MetricDataResults"]:
            raw[res["Id"]] = {str(t): v for t, v in zip(res.get("Timestamps") or [], res.get("Values") or [])}
    n_buckets = max(1, int(minutes * 60 // period))
    out = {}
    for i, fn in enumerate(names):
        f = fns.get(fn) or {"mem": 128, "arch": "x86_64"}
        d, n = raw.get("d%d" % i, {}), raw.get("n%d" % i, {})
        rates = [core.lambda_cost_per_day(d.get(t, 0.0), n.get(t, 0.0), f["mem"], f["arch"], period / 3600.0)
                 for t in sorted(set(d) | set(n))][-n_buckets:]
        out[fn] = [0.0] * (n_buckets - len(rates)) + rates
    return out


def fast_fuse(ctx, state, cfg, now, enforce, alarm):
    """v1.1.0: stop a runaway within minutes of a sustained-runaway alarm instead of the hourly two-strike fuse.

    2026-10-12: justhodl-guard-lambda-concurrency went to ALARM at 09:18, three minutes into the loop, and stayed
    there 4.4 days - its notification reached only an unconfirmed e-mail and a dead Telegram bot, and nothing
    acted on it.  Now the alarm itself is the trigger."""
    ff = state.setdefault("fast_fuse", {})
    last = ff.get("at")
    if last and (now - core.as_utc(last)).total_seconds() < FAST_FUSE_MIN_GAP_S:
        return {"checked": False, "reason": "fast fuse ran %ds ago" % (now - core.as_utc(last)).total_seconds()}
    name = alarm.get("AlarmName")
    costs = lambda_costs(ctx, 0.25)
    exempt = {n for n in costs if ctx.exempt(n)}
    total = sum(costs.values())
    floor = cfg["runaway_fn_usd_day"]
    hot = [fn for fn, usd in sorted(costs.items(), key=lambda kv: -kv[1])
           if fn not in exempt and usd >= floor and usd >= cfg["fast_fuse_min_share"] * total][:10]
    buckets = lambda_cost_buckets(ctx, hot) if hot else {}
    picks = core.fast_fuse_targets(costs, buckets, exempt, cfg)
    diffuse = False
    if not picks:                                   # v1.2.0: a storm spread over many functions, none dominant
        baseline, _ = core.baseline_from_daily((state.get("ce") or {}).get("daily") or {}, now.date(), cfg)
        cand = core.diffuse_targets(costs, baseline, exempt, cfg)
        if cand:
            buckets = lambda_cost_buckets(ctx, cand)
            picks = [fn for fn in cand if buckets.get(fn) and min(buckets[fn]) >= cfg["diffuse_min_fn_usd_day"]]
            diffuse, hot = bool(picks), cand
    new = [fn for fn in picks if ("lambda:" + fn) not in ctx.ledger]
    top = [(k, round(v, 2)) for k, v in sorted(costs.items(), key=lambda kv: -kv[1])[:8]]
    ff.update({"at": now.isoformat(), "alarm": name, "fleet_usd_day": round(total, 2), "hot": hot,
               "picks": picks, "new": new, "top": top, "diffuse": diffuse,
               "buckets": {fn: [round(x, 1) for x in buckets.get(fn, [])] for fn in hot}})
    if not new:
        record_event("fast-fuse-check", {"alarm": name, "fleet_usd_day": round(total, 2), "hot": hot, "picks": picks,
                                         "top": top, "enforce": enforce}, now)
        return {"checked": True, "alarm": name, "fleet_usd_day": round(total, 2), "hot": hot, "picks": picks,
                "new": []}
    entries = lv.lambda_discover(ctx, "FUSE", new)
    counts = apply_entries(ctx, entries, enforce, now)
    lines = ["Alarm %s: the fleet has been far above normal for 15 minutes." % name,
             "Fast fuse %s %d function(s) burning in every 5-minute bucket of the window%s:" % (
                 "throttled" if enforce else "would throttle", len(new), " (diffuse storm)" if diffuse else "")]
    lines += ["  %s  ~$%.0f/day  buckets %s" % (fn, costs[fn], [round(x) for x in buckets.get(fn, [])]) for fn in new]
    lines += ["Fleet Lambda rate ~$%.0f/day. Nothing else was touched." % total,
              "Reversal after the cause is fixed: invoke justhodl-spend-governor "
              "{\"action\":\"restore\",\"include_fuse\":true,\"only_ids\":[\"<function>\"]}."]
    notify("JustHodl runaway STOPPED: %s" % ", ".join(new[:3]), lines, "enforce" if enforce else "monitor")
    record_event("fast-fuse", {"alarm": name, "functions": new, "costs": {fn: costs[fn] for fn in new},
                               "buckets": {fn: buckets.get(fn) for fn in new}, "counts": counts,
                               "enforce": enforce}, now)
    return {"checked": True, "alarm": name, "fleet_usd_day": round(total, 2), "picks": picks, "new": new,
            "counts": counts}


def guardrail_check(ctx, state, now, mode):
    """v1.1.1: the guardrails watch themselves.  A runaway alarm that is deleted, disabled or no longer points at
    this function silently removes the fast fuse - report it (once a day) instead of finding out in a storm."""
    found = {a["AlarmName"]: a for a in client("cloudwatch").describe_alarms(
        AlarmNames=list(RUNAWAY_ALARMS)).get("MetricAlarms", [])}
    problems = []
    for name in RUNAWAY_ALARMS:
        a = found.get(name)
        if not a:
            problems.append("%s is missing" % name)
        elif a.get("ActionsEnabled") is False:
            problems.append("%s has its actions disabled" % name)
        elif not any(str(x).endswith(GOV_TOPIC_SUFFIX) for x in a.get("AlarmActions") or []):
            problems.append("%s no longer notifies the governor" % name)
    if int((state.get("s3_live") or {}).get("misses") or 0) >= 6:
        problems.append("the bucket's access log could not be read for 6 looks in a row (%s)" % ((state["s3_live"].get("last") or {}).get("reason")))
    g = state.setdefault("guardrails", {})
    g.update({"checked_at": now.isoformat(), "problems": problems})
    if problems and g.get("notified_day") != now.date().isoformat():
        g["notified_day"] = now.date().isoformat()
        notify("JustHodl guardrails degraded: %d problem(s)" % len(problems),
               problems + ["Re-arm with ops 6541 (aws/ops/STAGED/ops_6541_arm_runaway_guardrails.py, direct lane); "
                           "runbook docs/ops/RUNAWAY_GUARDRAILS.md."], mode)
    return {"problems": problems}


def cadence_check(ctx, state, now, mode, force=False):
    """v1.2.0 daily sentinel: every enabled scheduled trigger at most once per 24 h; faster ones are retimed (enforce)
    and recorded under state.cadence.fixed so {"action":"cadence_restore"} can put the old expression back."""
    exempt = {CADENCE_SELF} | set(ctx.control.get("cadence_exempt") or [])
    enforce = mode == "enforce" and bool(ctx.control.get("cadence_enforce", True))
    res = cs.run(client("events"), client("scheduler"), exempt, enforce, log=ctx.log,
                 max_fix=int(ctx.control.get("cadence_max_fix") or 50))
    c = state.setdefault("cadence", {})
    fixed = (c.get("fixed") or []) + [dict(f, at=now.isoformat()) for f in res["fixed"]]
    c.update({"day": now.date().isoformat(), "checked_at": now.isoformat(), "checked": res["checked"],
              "violators": res["violators"], "fixed": fixed[-300:], "errors": res["errors"]})
    if res["violators"]:
        lines = ["%d scheduled trigger(s) could run an engine more than once a day; %s:" % (
            len(res["violators"]), "retimed to once a day" if enforce else "NOT changed (report only)")]
        lines += ["  %s %s  %s  -> %s" % (v["kind"], v["name"], v["expr"], v.get("fn") or "?") for v in res["violators"][:40]]
        lines += ["Rule: config/cadence-floor.json. Undo one: invoke justhodl-spend-governor "
                  "{\"action\":\"cadence_restore\",\"names\":[\"<name>\"]} and add it to control.json cadence_exempt."]
        if res["errors"]:
            lines.append("Errors: %s" % "; ".join(res["errors"][:10]))
        notify("JustHodl cadence: %d trigger(s) faster than daily" % len(res["violators"]), lines, mode)
        record_event("cadence", {"violators": res["violators"], "fixed": res["fixed"], "errors": res["errors"],
                                 "enforce": enforce}, now)
    return {k: (len(v) if isinstance(v, list) else v) for k, v in res.items()}


def egress_check(state, ce, now, cfg, mode):
    """v1.2.0: S3 data-transfer-out of the last complete day above egress_alert_usd_day is reported once a day
    (the October 2026 site leak was ~118 GB/day = ~$10/day, invisible under the Lambda storm)."""
    by_day = core.egress_usd_by_day(ce.get("persistent_by_day") or {})
    yday = (now - timedelta(days=1)).date().isoformat()
    usd = by_day.get(yday, 0.0)
    out = {"day": yday, "usd": usd, "alert": usd >= cfg["egress_alert_usd_day"]}
    alerts = state.setdefault("alerts", {})
    if out["alert"] and alerts.get("egress_day") != now.date().isoformat():
        alerts["egress_day"] = now.date().isoformat()
        notify("JustHodl egress: $%.2f of data transfer out on %s" % (usd, yday),
               ["Data-transfer-out charges by day: %s" % json.dumps(dict(sorted(by_day.items())[-7:])),
                "At $0.09/GB that is ~%.0f GB. Runbook: docs/ops/RUNAWAY_GUARDRAILS.md (site egress)." % (usd / 0.09)], mode)
    return out


# ------------------------------------------------------------ v1.3.0: per-engine monthly cap (kill switch) --
def _floor5(t):
    return t.replace(minute=t.minute - t.minute % 5, second=0, microsecond=0)


def _metric_sums(fns, metric, start, end, period):
    """{fn: Sum of `metric` over [start, end)} in `period` buckets, batched so no call exceeds CloudWatch's limits."""
    points = max(1, int((end - start).total_seconds() // period))
    per_call = max(20, min(500, 90000 // points))
    out = {}
    for i in range(0, len(fns), per_call):
        chunk = fns[i:i + per_call]
        q = [{"Id": "m%d" % j, "ReturnData": True, "MetricStat": {
            "Metric": {"Namespace": "AWS/Lambda", "MetricName": metric, "Dimensions": [{"Name": "FunctionName", "Value": fn}]},
            "Period": period, "Stat": "Sum"}} for j, fn in enumerate(chunk)]
        token = None
        while True:
            kw = {"MetricDataQueries": q, "StartTime": start, "EndTime": end}
            if token:
                kw["NextToken"] = token
            r = client("cloudwatch").get_metric_data(**kw)
            for res in r["MetricDataResults"]:
                fn = chunk[int(res["Id"][1:])]
                out[fn] = out.get(fn, 0.0) + sum(res.get("Values") or [])
            token = r.get("NextToken")
            if not token:
                break
    return out


def days_read_back(ctx, m, fns, cfg, now):
    """v1.9.3: the record of normal days is the anomaly sentinel's only measure, so a day missing from it is read again from CloudWatch, which keeps it.
    Asked at most once a day, and only while a day is missing (about two cents for all fourteen).  A day that is there is never touched."""
    daily, today = m.setdefault("daily", {}), now.date()
    want = [(today - timedelta(days=i)).isoformat() for i in range(1, int(cfg["anom_baseline_days"]) + 1)]
    missing = sorted(d for d in want if d not in daily)
    if not missing or m.get("read_back_day") == today.isoformat():
        return []
    m["read_back_day"] = today.isoformat()
    start = datetime.fromisoformat(missing[0]).replace(tzinfo=timezone.utc)
    end = datetime.fromisoformat(missing[-1]).replace(tzinfo=timezone.utc) + timedelta(days=1)

    def by_day(metric, names):
        out = {}
        for i in range(0, len(names), 400):
            chunk, token = names[i:i + 400], None
            q = [{"Id": "m%d" % j, "ReturnData": True, "MetricStat": {"Period": 86400, "Stat": "Sum", "Metric": {
                "Namespace": "AWS/Lambda", "MetricName": metric, "Dimensions": [{"Name": "FunctionName", "Value": fn}]}}} for j, fn in enumerate(chunk)]
            while True:
                r = client("cloudwatch").get_metric_data(MetricDataQueries=q, StartTime=start, EndTime=end, **({"NextToken": token} if token else {}))
                for res in r["MetricDataResults"]:
                    for t, v in zip(res.get("Timestamps") or [], res.get("Values") or []):
                        k = (chunk[int(res["Id"][1:])], core.as_utc(t).date().isoformat())
                        out[k] = out.get(k, 0.0) + v
                token = r.get("NextToken")
                if not token:
                    break
        return out
    inv = by_day("Invocations", sorted(fns))
    if not inv:
        ctx.log("normal days: CloudWatch gave nothing for %s..%s" % (missing[0], missing[-1]))
        return []
    dur = by_day("Duration", sorted({fn for (fn, _), v in inv.items() if v > 0}))
    for d in missing:
        daily[d] = {fn: [round(v, 1), round(core.lambda_cost_usd(dur.get((fn, d), 0.0), v, fns[fn]["mem"], fns[fn]["arch"]), 6)] for (fn, day), v in inv.items() if day == d and v > 0}
    record_event("normal-days-read-back", {"days": {d: [len(daily[d]), round(sum(x[1] for x in daily[d].values()), 2)] for d in missing}}, now)
    ctx.log("normal days read back from CloudWatch: %d (%s..%s)" % (len(missing), missing[0], missing[-1]))
    return missing


def ran_lately(ctx, names, state):
    """v1.8.0: the engines worth asking about this hour - CloudWatch's own list of what reported in the last 3 hours, plus whatever
    the last two reads saw running.  None when the list cannot be read (then every engine is asked, as until v1.7.2)."""
    try:
        seen = set()
        for page in client("cloudwatch").get_paginator("list_metrics").paginate(Namespace="AWS/Lambda", MetricName="Invocations",
                                                                               RecentlyActive="PT3H"):
            for m in page.get("Metrics", []):
                d = m.get("Dimensions") or []
                if len(d) == 1 and d[0].get("Name") == "FunctionName":
                    seen.add(d[0]["Value"])
    except Exception as e:  # noqa: BLE001
        ctx.log("recently active list unreadable (%s) - asking for every engine" % lv.err_code(e))
        return None
    seen |= set((state.get("meter") or {}).get("ran") or [])
    return [n for n in names if n in seen] or None


def account_invocations(start, end, period):
    """Every invocation in the account over the window: one number that proves the per-engine read missed nobody."""
    r = client("cloudwatch").get_metric_data(StartTime=start, EndTime=end, MetricDataQueries=[{"Id": "all", "ReturnData": True, "MetricStat": {
        "Metric": {"Namespace": "AWS/Lambda", "MetricName": "Invocations"}, "Period": period, "Stat": "Sum"}}])
    return sum(sum(x.get("Values") or []) for x in r["MetricDataResults"])


def meter(ctx, state, cfg, now, force=False):
    """Month-to-date Lambda cost per function, accumulated from CloudWatch every meter_interval_h (Invocations for
    every function, Duration only for the ones that ran: ~$0.01 a read).  Once a day the sum is re-read from the
    start of the month so late-landing points cannot drift it.  -> {ran, window_h, rate: {fn: usd/day}}"""
    m = state.setdefault("meter", {})
    end = _floor5(now - timedelta(minutes=cfg["meter_lag_min"]))
    month = core.month_key(now)
    if m.get("month") != month:
        if m.get("month"):
            record_event("meter-month-close", {"month": m.get("month"), "mtd": m.get("mtd"), "reads": m.get("reads")}, now)
        # v1.9.2: the per-day record (the anomaly sentinel's baselines: the last 14 complete days) is not a month's
        # figure and stays through the rollover. Until 2027-01-01 it was cleared with the month, so the first windows of
        # every month measured each engine against the 600-invocation floor instead of 3x its own median day, and
        # justhodl-symdir (2,359 invocations) and justhodl-edgar-insiders (1,869) were held 6 h at 03:07 UTC (#236).
        daily = m.get("daily") or {}
        m.clear()
        m.update({"month": month, "mtd": {}, "rate": {}, "reads": 0, "end": None, "reconciled_day": None, "daily": daily})
    last = core.as_utc(m["end"]) if m.get("end") else None
    if not force and last is not None and (now - last).total_seconds() < cfg["meter_interval_h"] * 3600 - 120:
        return {"ran": False, "window_h": 0.0, "rate": m.get("rate") or {}}
    fns = {f["name"]: f for f in lv.list_functions(ctx)}
    names = sorted(fns)
    today = now.date().isoformat()
    try:
        days_read_back(ctx, m, fns, cfg, now)
    except Exception as e:  # noqa: BLE001 - without them the sentinel measures against its floor, as for a new engine
        ctx.log("normal days could not be read back: %s" % lv.err_code(e))

    def read(start, end_r, period, some=None):
        inv = _metric_sums(some or names, "Invocations", start, end_r, period)
        if some:
            total = account_invocations(start, end_r, period)
            if sum(inv.values()) < 0.98 * total - 5:                  # someone ran who is not on the list: ask for everyone
                ctx.log("meter: %d of %d runs explained by the active list - asking for every engine" % (sum(inv.values()), total))
                inv = _metric_sums(names, "Invocations", start, end_r, period)
        active = [fn for fn in names if inv.get(fn, 0) > 0]
        dur = _metric_sums(active, "Duration", start, end_r, period) if active else {}
        err = _metric_sums(active, "Errors", start, end_r, period) if active else {}
        usd = {fn: core.lambda_cost_usd(dur.get(fn, 0.0), inv.get(fn, 0.0), fns[fn]["mem"], fns[fn]["arch"]) for fn in active}
        return inv, active, err, usd

    out = {"ran": False, "window_h": 0.0, "rate": m.get("rate") or {}, "reconciled": False}
    # 1. incremental window since the last read (what the anomaly sentinel and the fuse look at)
    if last is not None:
        start = max(last, end - timedelta(hours=24))
        if end > start:
            inv, active, err, usd = read(start, end, 300, None if force else ran_lately(ctx, names, state))
            hours = (end - start).total_seconds() / 3600.0
            mtd = m.setdefault("mtd", {})
            for fn, v in usd.items():
                mtd[fn] = round(mtd.get(fn, 0.0) + v, 6)
            # v1.4.0: per-day record for the anomaly baselines (a window is booked on the day it ends)
            day = m.setdefault("daily", {}).setdefault(end.date().isoformat(), {})
            for fn in active:
                row = day.get(fn) or [0.0, 0.0]
                day[fn] = [round(row[0] + inv.get(fn, 0.0), 1), round(row[1] + usd.get(fn, 0.0), 6)]
            for old_day in sorted(m["daily"])[:-int(cfg["anom_baseline_days"]) - 1]:
                del m["daily"][old_day]
            m["rate"] = {fn: round(v * 24.0 / hours, 4) for fn, v in usd.items() if v} if hours else {}
            m.update({"end": end.isoformat(), "reads": int(m.get("reads") or 0) + 1, "last_window_h": round(hours, 2),
                      "last_reconcile": False, "active": len(active), "ran": sorted(set(active) | set(m.get("ran_before") or [])), "ran_before": active})
            out.update({"ran": True, "window_h": hours, "rate": m["rate"],
                        "window": {"inv": {fn: inv.get(fn, 0.0) for fn in active}, "usd": usd, "err": {fn: err.get(fn, 0.0) for fn in active}}})
            ctx.log("meter: %.1f h window, %d functions ran, fleet $%.2f/day; month-to-date top: %s" % (
                hours, len(active), sum(m["rate"].values()),
                ", ".join("%s $%.2f" % kv for kv in sorted(m["mtd"].items(), key=lambda kv: -kv[1])[:3])))
    # 2. once a day (and on the first read of a month) the month-to-date sum is re-read from the 1st, so late metric
    #    points cannot drift it; the daily record above is left alone
    if m.get("reconciled_day") != today or last is None:
        start = core.month_start(now)
        end_r = end.replace(minute=0, second=0, microsecond=0)
        if end_r > start:
            inv, active, err, usd = read(start, end_r, 3600)
            m["mtd"] = {fn: round(v, 6) for fn, v in usd.items() if v}
            m["reconciled_day"] = today
            hours = (end_r - start).total_seconds() / 3600.0
            if last is None:
                m.update({"end": end_r.isoformat(), "reads": int(m.get("reads") or 0) + 1, "last_window_h": round(hours, 2),
                          "last_reconcile": True, "active": len(active), "rate": {}})
                out.update({"ran": True, "window_h": hours, "rate": {}, "reconciled": True})
            else:
                m["reads"] = int(m.get("reads") or 0) + 1
                out["reconciled"] = True
            ctx.log("meter: reconciled %.1f h from the 1st, %d functions ran; month-to-date top: %s" % (
                hours, len(active), ", ".join("%s $%.2f" % kv for kv in sorted(m["mtd"].items(), key=lambda kv: -kv[1])[:3])))
    return out


def anomaly_sentinel(ctx, state, cfg, now, enforce, window):
    """v1.4.0: compare the last metered window of every engine with its own baseline; hold storms for a cooldown."""
    an = state.setdefault("anomalies", {})
    m = state.get("meter") or {}
    exempt = {fn for fn in window["inv"] if ctx.exempt(fn)}
    base = core.anomaly_baselines(m.get("daily") or {}, now.date().isoformat(), cfg["anom_baseline_days"])
    found = core.anomalies(window["inv"], window["usd"], window["err"], base, exempt, cfg)
    suspects = an.get("suspects") or {}
    holds = an.setdefault("holds", {})          # fn -> count this month
    if an.get("month") != core.month_key(now):
        an.update({"month": core.month_key(now), "holds": {}})
        holds = an["holds"]
    trip, errors_only, watch = [], [], {}
    for a in found:
        fn, kinds = a["fn"], a["kind"].split("+")
        if kinds == ["errors"]:
            errors_only.append(a)
            continue
        prior = suspects.get(fn)
        recent = prior and 0.5 <= (now - core.as_utc(prior)).total_seconds() / 3600.0 <= 4.0
        if "hard" in kinds or recent:
            trip.append(a)
        else:
            watch[fn] = now.isoformat()
    an["suspects"] = watch
    an["last"] = {"at": now.isoformat(), "found": found[:50], "baselines": len(base)}
    held, capped, entries = [], [], []
    for a in trip:
        fn = a["fn"]
        e = ctx.ledger.get("lambda:" + fn)
        if e:
            continue                                    # already held by something (FREEZE, FUSE, CAP, ANOM)
        holds[fn] = int(holds.get(fn, 0)) + 1
        if holds[fn] >= int(cfg["anom_max_holds_month"]) or a["usd"] >= cfg["anom_perm_usd"]:
            stage = "CAP"
            capped.append(fn)
        else:
            stage = "ANOM"
            held.append(fn)
        extra = {"anomaly": a, "hold_no": holds[fn]}
        if stage == "ANOM":
            extra["release_after"] = (now + timedelta(hours=cfg["anom_cooldown_h"])).isoformat()
        else:
            extra.update(cap_usd=cfg["engine_cap_usd_month"], usd_at_cap=float((m.get("mtd") or {}).get(fn) or 0.0),
                         capped_at=now.isoformat(), capped_from="ANOM")
        entries += [dict(x, **extra) for x in lv.lambda_discover(ctx, stage, [fn])]
    counts = apply_entries(ctx, entries, enforce, now) if entries else {}
    if trip:
        lines = ["%s: %d engine(s) far outside their own normal day%s:" % (
            "ANOMALY - engine held" if enforce else "[monitor] anomaly", len(trip), "" if enforce else " (nothing changed)")]
        for a in trip:
            lines.append("  %-44s %s: %d runs, $%.2f, %d errors in %.1f h (normal day: <= %d runs, $%.2f; %d days of history)%s" % (
                a["fn"], a["kind"], a["inv"], a["usd"], a["err"], window.get("hours", 1.0), a["limit"]["inv"], a["limit"]["usd"],
                a["baseline_days"], " -> STAYS OFF until you release it" if a["fn"] in capped else ""))
        lines += ["", "Held engines come back by themselves after %.0f h; the third hold in a month, or one look over $%.0f, stays off until "
                      "{\"action\":\"release_cap\",\"function\":F,\"confirm\":F}. Release one early: "
                      "{\"action\":\"release_anomaly\",\"function\":F}. Runbook: docs/ops/SPEND_GOVERNOR.md." % (cfg["anom_cooldown_h"], cfg["anom_perm_usd"])]
        if errors_only:
            lines.append("Error storms (reported, not held): " + ", ".join("%s %d/%d" % (a["fn"], a["err"], a["inv"]) for a in errors_only[:10]))
        notify("JustHodl anomaly: %s" % ", ".join(a["fn"] for a in trip[:3]), lines, "enforce" if enforce else "monitor")
        record_event("anomaly", {"trip": trip, "held": held, "capped": capped, "counts": counts, "enforce": enforce}, now)
    elif errors_only:
        day = now.date().isoformat()
        seen = an.get("errors_notified") or {}
        fresh = [a for a in errors_only if a["fn"] not in set(seen.get("fns") or []) or seen.get("day") != day]
        if fresh:
            an["errors_notified"] = {"day": day, "fns": sorted({a["fn"] for a in errors_only} | (set(seen.get("fns") or []) if seen.get("day") == day else set()))}
            notify("JustHodl error storm: %s" % ", ".join(a["fn"] for a in fresh[:3]),
                   ["%d engine(s) failing most of their runs this hour (reported once a day, not held):" % len(fresh)] +
                   ["  %-44s %d errors of %d runs" % (a["fn"], a["err"], a["inv"]) for a in fresh[:20]], "enforce" if enforce else "monitor")
            record_event("error-storm", {"functions": [(a["fn"], a["err"], a["inv"]) for a in fresh]}, now)
    return {"found": len(found), "suspects": sorted(watch), "held": held, "capped": capped, "errors": [a["fn"] for a in errors_only],
            "counts": counts}


def anomaly_releases(ctx, state, now):
    """Release ANOM holds whose cooldown has passed (the fix is automatic both ways)."""
    done = []
    for e in list(ctx.ledger.values()):
        if e.get("stage") != "ANOM" or not e.get("release_after"):
            continue
        if core.as_utc(e["release_after"]) > now:
            continue
        try:
            status = lv.lambda_restore(ctx, e)
        except Exception as ex:  # noqa: BLE001
            ctx.log("anomaly release %s failed: %s" % (e["id"], lv.err_code(ex)))
            continue
        ctx.ledger.pop(e["key"], None)
        done.append((e["id"], status))
    if done:
        notify("JustHodl anomaly hold released: %s" % ", ".join(fn for fn, _ in done[:3]),
               ["Cooldown over; running again at the previous concurrency: %s" % ", ".join("%s (%s)" % d for d in done),
                "If it storms again it is held again; the third hold this month stays off until you release it."], "enforce")
        record_event("anomaly-release", {"released": done}, now)
    return done


def action_anomaly_selftest(event, context):
    """Synthetic storm window for the canary: detection -> hold (ANOM, cooldown) -> release_anomaly -> restored.
    While the fleet is frozen the canary is already held, so only the detection half runs."""
    fn = event.get("function") or CANARY_PREFIX
    if not fn.startswith(CANARY_PREFIX):
        return {"error": "anomaly_selftest only runs on functions named %s*" % CANARY_PREFIX}
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    window = {"inv": {fn: 10000.0}, "usd": {fn: cfg["anom_hard_usd"] + 1.0}, "err": {fn: 0.0}, "hours": 1.0}
    base = core.anomaly_baselines((state.get("meter") or {}).get("daily") or {}, now.date().isoformat(), cfg["anom_baseline_days"])
    found = core.anomalies(window["inv"], window["usd"], window["err"], base, set(), cfg)
    detected = any(a["fn"] == fn and "hard" in a["kind"] for a in found)
    frozen = fn in {e["id"] for e in ctx.ledger.values()} or state.get("stage") == "FREEZE"
    if frozen:
        return {"ok": detected, "function": fn, "detected": detected, "hold_path": "not exercised (fleet frozen; cap_selftest covers the hold/release ledger path)"}
    before = lv.reserved_of(ctx, fn)
    res = anomaly_sentinel(ctx, state, cfg, now, True, window)
    held = lv.reserved_of(ctx, fn)
    e = dict(ctx.ledger.get("lambda:" + fn) or {})
    s3_put_json("state.json", state)
    rel = action_release_anomaly({"function": fn}, context)
    state = s3_get_json("state.json", None)
    an = state.setdefault("anomalies", {})
    (an.get("holds") or {}).pop(fn, None)                      # the self-test must not count as a real hold
    s3_put_json("state.json", state)
    after = lv.reserved_of(ctx, fn)
    ok = detected and fn in res.get("held", []) and held == 0 and e.get("stage") == "ANOM" and bool(rel.get("released")) and after == before
    return {"ok": ok, "function": fn, "detected": detected, "before": before, "held": held, "ledger_stage": e.get("stage"),
            "release_after": e.get("release_after"), "release": rel, "after": after}


def action_storm_selftest(event, context):
    """v1.8.0: a made-up reading of a write storm by the canary -> held within the tick -> released.  No real writes are made."""
    fn = event.get("function") or CANARY_PREFIX
    if not fn.startswith(CANARY_PREFIX):
        return {"error": "storm_selftest only runs on functions named %s*" % CANARY_PREFIX}
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    if ("lambda:" + fn) in ctx.ledger:
        return {"error": "the canary is already held"}
    kept = json.loads(json.dumps(state.get("s3_live") or {}))
    before = lv.reserved_of(ctx, fn)
    usd = min(cfg["s3_writer_usd_hard"] + 1.0, cfg["anom_perm_usd"] - 0.5)       # over the line, under the one that needs a release by hand
    res = s3_watch(ctx, state, cfg, now, True, {"ok": True, "hours": 1.0, "usd_requests": usd, "usd_out": 0.0, "gb_out": 0.0, "who": [
        {"kind": "role", "name": fn, "writes": int(usd / (sl.USD_WRITE + sl.USD_ARCHIVE)), "reads": 0, "usd": usd}]})
    held = lv.reserved_of(ctx, fn)
    state["s3_live"] = kept                                    # the made-up reading must not count as spend
    s3_put_json("state.json", state)
    rel = action_release_anomaly({"function": fn}, context)
    state = s3_get_json("state.json", None)
    ((state.get("anomalies") or {}).get("holds") or {}).pop(fn, None)
    s3_put_json("state.json", state)
    after = lv.reserved_of(ctx, fn)
    return {"ok": fn in res.get("held", []) and held == 0 and after == before, "function": fn, "before": before, "held": held, "after": after,
            "writes_simulated": int(usd / (sl.USD_WRITE + sl.USD_ARCHIVE)), "release": rel}


def action_release_anomaly(event, context):
    """{"action":"release_anomaly","function":F}: the hold ends now instead of after its cooldown; it still counts toward the third.
    v1.9.3: with "false_alarm": "<why>" the hold was the guard's own mistake and is taken off the month's count too ("holds": how many, one if not said).
    That works for a hold that already ended.  Nothing else changes, and it never touches an engine under CAP."""
    fn, why = event.get("function"), str(event.get("false_alarm") or "").strip()
    now = now_utc()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    e = ctx.ledger.get("lambda:" + (fn or ""))
    counted = (state.get("anomalies") or {}).get("holds") or {}
    off = min(int(counted.get(fn) or 0), max(1, int(event.get("holds") or 1))) if why and (not e or e.get("stage") == "ANOM") else 0
    if not off and (not e or e.get("stage") != "ANOM"):
        return {"error": "%s is not held by the anomaly sentinel" % fn, "stage": (e or {}).get("stage")}
    out = {"released": []}
    if e:
        e["release_after"] = now.isoformat()
        out["released"] = anomaly_releases(ctx, state, now)
    if off:
        counted[fn] = int(counted[fn]) - off
        if not counted[fn]:
            counted.pop(fn)
        out.update({"taken_off": off, "holds_left": int(counted.get(fn) or 0)})
        record_event("anomaly-false-alarm", {"function": fn, "why": why[:300], "taken_off": off, "holds_left": out["holds_left"]}, now)
    s3_put_json("state.json", state)
    return out


def engine_caps(ctx, state, cfg, now, enforce):
    """Hold every function whose month-to-date Lambda cost reached its cap (stage CAP: manual release only)."""
    m = state.get("meter") or {}
    caps = state.setdefault("caps", {})
    released = caps.get("released") or {}
    overrides = ctx.control.get("engine_caps") or {}
    exempt = {fn for fn in (m.get("mtd") or {}) if ctx.exempt(fn)}
    breaches = core.cap_breaches(m.get("mtd") or {}, overrides, cfg["engine_cap_usd_month"], released, exempt)
    already = {fn for fn, usd, cap in breaches if (ctx.ledger.get("lambda:" + fn) or {}).get("stage") == "CAP"}
    new = [(fn, usd, cap) for fn, usd, cap in breaches if fn not in already]
    out = {"breaches": [(fn, usd, cap) for fn, usd, cap in breaches], "new": [fn for fn, _, _ in new], "counts": {}}
    if not new:
        return out
    if not enforce:
        seen = caps.get("monitor_notified") or {}
        if seen.get("day") == now.date().isoformat() and {fn for fn, _, _ in new} <= set(seen.get("fns") or []):
            return out
        caps["monitor_notified"] = {"day": now.date().isoformat(), "fns": sorted({fn for fn, _, _ in new} | set(seen.get("fns") or []))}
    entries, upgraded = [], []
    for fn, usd, cap in new:
        e = ctx.ledger.get("lambda:" + fn)
        if e:                                           # already held by BRAKE / FREEZE / FUSE: the cap outranks them all
            if enforce:
                e.update(stage="CAP", capped_from=e.get("stage"), capped_at=now.isoformat(), cap_usd=cap, usd_at_cap=usd)
            upgraded.append(fn)
        else:
            entries += [dict(x, cap_usd=cap, usd_at_cap=usd, capped_at=now.isoformat())
                        for x in lv.lambda_discover(ctx, "CAP", [fn])]
    counts = apply_entries(ctx, entries, enforce, now) if entries else {}
    if upgraded:
        counts["upgraded"] = len(upgraded)
    out["counts"] = counts
    caps.setdefault("history", []).append({"at": now.isoformat(), "functions": [fn for fn, _, _ in new], "enforce": enforce})
    del caps["history"][:-200]
    lines = ["%s: %d engine(s) reached the $%.0f-per-month Lambda cost cap and %s:" % (
        "ENGINE SHUT DOWN" if enforce else "[monitor] engine cap", len(new), cfg["engine_cap_usd_month"],
        "are now held at concurrency 0" if enforce else "would be held at concurrency 0")]
    lines += ["  %-44s $%.2f this month (cap $%.0f)" % (fn, usd, cap) for fn, usd, cap in new]
    lines += ["",
              "They stay off: not the 1st of the month, not a budget raise, not a plain restore brings them back.",
              "After you have fixed the cause, re-enable ONE engine with:",
              "  invoke justhodl-spend-governor {\"action\":\"release_cap\",\"function\":\"<name>\",\"confirm\":\"<name>\",\"reason\":\"...\"}",
              "(the $%.0f counter then starts again from zero for that engine). Raise one engine's own cap in control.json "
              "engine_caps. Runbook: docs/ops/SPEND_GOVERNOR.md." % cfg["engine_cap_usd_month"]]
    notify("JustHodl ENGINE SHUT DOWN: %s" % ", ".join(fn for fn, _, _ in new[:3]), lines, "enforce" if enforce else "monitor")
    record_event("engine-cap", {"functions": [(fn, usd, cap) for fn, usd, cap in new], "counts": counts, "enforce": enforce}, now)
    return out


def hold_under_cap(ctx, fn, reason, now, extra=None):
    """Hold `fn` at concurrency 0 under stage CAP (manual release only): the lever behind the operator hold and the
    trigger cap.  Returns a status string; never raises for an unreadable function."""
    if ctx.exempt(fn):
        return "exempt (control plane)"
    e = ctx.ledger.get("lambda:" + fn)
    if e:
        if e.get("stage") == "CAP":
            return "already held by CAP"
        e.update(stage="CAP", capped_from=e.get("stage"), capped_at=now.isoformat(), reason=(reason or "")[:300], operator_hold=True)
        e.update(extra or {})
        return "upgraded from %s" % e["capped_from"]
    entries = [dict(x, capped_at=now.isoformat(), reason=(reason or "")[:300], operator_hold=True, **(extra or {}))
               for x in lv.lambda_discover(ctx, "CAP", [fn])]
    if not entries:
        try:
            cur = lv.reserved_of(ctx, fn)
        except Exception as ex:  # noqa: BLE001
            return "function not readable: %s" % lv.err_code(ex)
        return "nothing to do (reserved %s)" % cur
    counts = apply_entries(ctx, entries, True, now)
    return "held (%s)" % json.dumps(counts)


def action_hold(event, context):
    """Operator switch-off: hold a function at concurrency 0 under stage CAP (manual release only) - for engines that
    have no trigger to disable (API / URL handlers) or that Khalid retired.  {"action":"hold","function":F,"confirm":F,"reason":...}"""
    fn = event.get("function")
    if not fn or event.get("confirm") != fn:
        return {"error": "hold needs function and confirm equal to the function name"}
    now = now_utc()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    if ctx.exempt(fn):
        return {"error": "%s is exempt (control plane)" % fn}
    status = hold_under_cap(ctx, fn, event.get("reason"), now)
    if status.startswith("nothing to do") or status.startswith("function not readable"):
        return {"function": fn, "status": status}
    s3_put_json("state.json", state)
    record_event("operator-hold", {"function": fn, "status": status, "reason": event.get("reason")}, now)
    return {"function": fn, "status": status, "reserved": lv.reserved_of(ctx, fn)}


# ------------------------------------------------------------------- the trigger cap's shutdown (v1.6.0) --
# chain_guard (aws/shared) refuses an engine start past config/trigger-limits.json and writes one breach record per
# (day, source, target, rule) into the ledger table, then asks {"action":"trigger_breach","breach_id":...}.  The record
# is the evidence: this action reads it, holds the engines it names under stage CAP (manual release_cap only), marks it
# applied and records a 'trigger-breach' event (GitHub issue + e-mail).  Every tick sweeps records still pending (the
# engine's call found the governor busy).  Nothing here is reversible by code: release_cap is Khalid's lever.
TRIGGER_TABLE = os.environ.get("TRIGGER_LEDGER_TABLE", "justhodl-event-breaker")


def _breach_get(bid):
    item = client("dynamodb").get_item(TableName=TRIGGER_TABLE, Key={"pk": {"S": bid}}).get("Item")
    if not item or (item.get("kind") or {}).get("S") != "breach":
        return None
    doc = json.loads((item.get("doc") or {}).get("S") or "{}")
    doc["status"] = (item.get("status") or {}).get("S")
    return doc


def _breach_mark(bid, status, result):
    # every attribute aliased: `status` and `result` are DynamoDB reserved words (ops 6718 found `result`)
    client("dynamodb").update_item(TableName=TRIGGER_TABLE, Key={"pk": {"S": bid}},
                                   UpdateExpression="SET #s = :s, #at = :at, #r = :r",
                                   ExpressionAttributeNames={"#s": "status", "#at": "applied_at", "#r": "result"},
                                   ExpressionAttributeValues={":s": {"S": status}, ":at": {"S": now_utc().isoformat()}, ":r": {"S": json.dumps(result, default=str)[:3000]}})


def _breach_finish(ctx, bid, doc, results, now, enforce, via):
    """The alert first (it must reach Khalid whatever else fails), then the record's mark."""
    _breach_event(doc, results, now, via)
    status = "applied" if enforce else "monitored"
    try:
        _breach_mark(bid, status, results)
    except Exception as e:  # noqa: BLE001 - the hold and the alert stand; the sweep retries the mark
        ctx.log("breach %s: mark failed: %s" % (bid, lv.err_code(e)))
        status = "applied_unmarked"
    return status


def apply_breach(ctx, state, doc, now, enforce=True):
    """Hold every engine a breach record names.  -> {function: status}."""
    reason = "trigger cap: %s %s -> %s (%s, limit %s) chain %s" % (doc.get("kind"), doc.get("source"), doc.get("target"), doc.get("reason"),
                                                                   doc.get("limit"), " > ".join((doc.get("lineage") or {}).get("path") or []))
    results = {}
    for fn in doc.get("hold") or []:
        if not enforce:
            results[fn] = "monitor mode: would hold"
            continue
        try:
            results[fn] = hold_under_cap(ctx, fn, reason, now, extra={"trigger_breach": doc.get("id")})
        except Exception as e:  # noqa: BLE001
            results[fn] = "hold failed: %s" % lv.err_code(e)
    return results


def _breach_event(doc, results, now, via):
    body = {"breach_id": doc.get("id"), "source": doc.get("source"), "target": doc.get("target"), "kind": doc.get("kind"), "rule": doc.get("reason"),
            "limit": doc.get("limit"), "observed": doc.get("observed"), "chain": doc.get("lineage"), "held": results, "via": via,
            "release": 'one per engine: {"action":"release_cap","function":F,"confirm":F,"reason":"..."} on justhodl-spend-governor'}
    record_event("trigger-breach", body, now)
    notify("JustHodl trigger cap: engines shut down (%s -> %s, %s)" % (doc.get("source"), doc.get("target"), doc.get("reason")),
           ["%s started %s past the trigger cap (%s, limit %s). Chain: %s. Held under CAP (manual release only): %s. Record %s." % (
               doc.get("source"), doc.get("target"), doc.get("reason"), doc.get("limit"), " > ".join((doc.get("lineage") or {}).get("path") or []),
               json.dumps(results), doc.get("id"))], "enforce")


def action_trigger_breach(event, context):
    bid = str(event.get("breach_id") or "")
    if not bid.startswith("breach#"):
        return {"error": "trigger_breach needs breach_id (breach#...)"}
    now = now_utc()
    try:
        doc = _breach_get(bid)
    except Exception as e:  # noqa: BLE001
        return {"error": "ledger unreadable: %s" % lv.err_code(e)}
    if doc is None:
        return {"error": "no such breach record", "breach_id": bid}
    if doc.get("status") == "applied":
        return {"breach_id": bid, "status": "already applied"}
    control = load_control()
    enforce = control.get("mode") == "enforce"
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    results = apply_breach(ctx, state, doc, now, enforce)
    s3_put_json("state.json", state)
    status = _breach_finish(ctx, bid, doc, results, now, enforce, "direct")
    return {"breach_id": bid, "status": status, "held": results}


def sweep_breaches(ctx, state, now, enforce):
    """Apply breach records still pending (their engine found the governor busy).  -> {"pending": n, "applied": [...]}"""
    ddb = client("dynamodb")
    items, tok = [], None
    while True:
        kw = {"TableName": TRIGGER_TABLE, "FilterExpression": "kind = :k AND #s = :p", "ExpressionAttributeNames": {"#s": "status"},
              "ExpressionAttributeValues": {":k": {"S": "breach"}, ":p": {"S": "pending"}}}
        if tok:
            kw["ExclusiveStartKey"] = tok
        resp = ddb.scan(**kw)
        items += resp.get("Items", [])
        tok = resp.get("LastEvaluatedKey")
        if not tok or len(items) > 500:
            break
    applied = []
    for item in items:
        bid = item["pk"]["S"]
        doc = json.loads((item.get("doc") or {}).get("S") or "{}")
        results = apply_breach(ctx, state, doc, now, enforce)
        status = _breach_finish(ctx, bid, doc, results, now, enforce, "sweep")
        applied.append({"breach_id": bid, "held": results, "status": status})
    return {"pending": len(items), "applied": applied}


def action_caps(event, context):
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ledger = state.get("ledger") or {}
    m = state.get("meter") or {}
    held = sorted((e["id"], e.get("usd_at_cap"), e.get("capped_at")) for e in ledger.values() if e.get("stage") == "CAP")
    top = sorted((m.get("mtd") or {}).items(), key=lambda kv: -kv[1])[:25]
    return {"version": core.VERSION, "cap_usd_month": cfg["engine_cap_usd_month"], "overrides": control.get("engine_caps") or {},
            "meter": {k: v for k, v in m.items() if k not in ("mtd", "rate")}, "held": held,
            "released": (state.get("caps") or {}).get("released") or {},
            "month_to_date_top": [(fn, round(v, 3)) for fn, v in top]}


def action_release_cap(event, context):
    fn = event.get("function")
    if not fn or event.get("confirm") != fn:
        return {"error": "release_cap needs function and confirm equal to the function name"}
    now = now_utc()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    e = ctx.ledger.get("lambda:" + fn)
    if not e or e.get("stage") != "CAP":
        return {"error": "%s is not held by the engine cap" % fn, "stage": (e or {}).get("stage")}
    prior = e.get("capped_from")
    if prior in ("BRAKE", "FREEZE", "FUSE") and state.get("stage") in ("BRAKE", "FREEZE"):
        e.update(stage=prior)                                    # the fleet is still held: hand it back to that hold
        status = "handed back to %s (the fleet is in %s)" % (prior, state.get("stage"))
    else:
        try:
            status = lv.lambda_restore(ctx, e)
        except Exception as ex:  # noqa: BLE001
            return {"error": "restore failed: %s" % lv.err_code(ex)}
        ctx.ledger.pop(e["key"], None)
    mtd = float(((state.get("meter") or {}).get("mtd") or {}).get(fn) or 0.0)
    state.setdefault("caps", {}).setdefault("released", {})[fn] = {"at": now.isoformat(), "mtd_at_release": mtd,
                                                                    "reason": (event.get("reason") or "")[:300]}
    s3_put_json("state.json", state)
    record_event("release-cap", {"function": fn, "status": status, "mtd_at_release": mtd, "reason": event.get("reason")}, now)
    notify("JustHodl engine re-enabled by operator: %s" % fn,
           ["%s: %s. Lambda cost so far this month $%.2f; the cap counts from zero again. Reason: %s" % (
               fn, status, mtd, event.get("reason") or "-")], "enforce")
    return {"function": fn, "status": status, "mtd_at_release": mtd}


def action_cap_selftest(event, context):
    """Live round trip of the kill switch on the canary: cap -> held -> release_cap -> restored."""
    fn = event.get("function") or CANARY_PREFIX
    if not fn.startswith(CANARY_PREFIX):
        return {"error": "cap_selftest only runs on functions named %s*" % CANARY_PREFIX}
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    before = lv.reserved_of(ctx, fn)
    state.setdefault("meter", {}).setdefault("mtd", {})[fn] = cfg["engine_cap_usd_month"] + 1.0   # pretend it burned
    res = engine_caps(ctx, state, cfg, now, True)
    held = lv.reserved_of(ctx, fn)
    e = ctx.ledger.get("lambda:" + fn) or {}
    s3_put_json("state.json", state)
    rel = action_release_cap({"function": fn, "confirm": fn, "reason": "cap_selftest"}, context)
    state = s3_get_json("state.json", None)
    state["meter"]["mtd"].pop(fn, None)
    (state.get("caps") or {}).get("released", {}).pop(fn, None)
    s3_put_json("state.json", state)
    after = lv.reserved_of(ctx, fn)
    handed_back = str(rel.get("status") or "").startswith("handed back")   # the fleet is frozen: the canary stays held
    ok = fn in res.get("new", []) and held == 0 and e.get("stage") == "CAP" and (
        (rel.get("status") == "restored" and after == before) or (handed_back and after == 0))
    return {"ok": ok, "function": fn, "before": before, "held": held, "ledger_stage": e.get("stage"), "release": rel, "after": after}


def action_cadence_restore(event, context):
    now = now_utc()
    state = s3_get_json("state.json", None) or new_state(now)
    names = set(event.get("names") or [])
    fixed = (state.get("cadence") or {}).get("fixed") or []
    done, keep = [], []
    for f in fixed:
        if names and f["name"] not in names:
            keep.append(f)
            continue
        try:
            f["restore"] = cs.restore(f, client("events"), client("scheduler"))
            done.append(f)
        except Exception as e:  # noqa: BLE001
            f["restore"] = "failed:" + lv.err_code(e)
            keep.append(f)
    state.setdefault("cadence", {})["fixed"] = keep
    s3_put_json("state.json", state)
    record_event("cadence-restore", {"restored": [f["name"] for f in done], "reason": event.get("reason")}, now)
    return {"restored": [(f["kind"], f["name"], f["before"]["expr"]) for f in done], "remaining": len(keep)}


def alarm_trigger(event, context, alarm):
    now = now_utc()
    name, alarm_state = alarm.get("AlarmName"), alarm.get("NewStateValue")
    if name not in RUNAWAY_ALARMS + (LOGS_ALARM,) or alarm_state != "ALARM":
        return {"trigger": "alarm", "alarm": name, "state": alarm_state, "action": "none"}
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    cfg = core.merged_cfg(control.get("thresholds"))
    res = (logs_fuse if name == LOGS_ALARM else fast_fuse)(ctx, state, cfg, now, control.get("mode") == "enforce", alarm)
    state.update({"version": core.VERSION, "updated_at": now.isoformat()})
    s3_put_json("state.json", state)
    res.update({"trigger": "alarm", "alarm": name, "logs": ctx.logs[-10:]})
    return res


# ------------------------------------------------------------------ v1.8.0: the hour the bill cannot see --
def hold_storms(ctx, state, cfg, now, enforce, storms, what, lines):
    """Hold engines the way the anomaly sentinel does: 6 h under ANOM, the third hold of a month under CAP (manual release only).
    storms: [{fn, usd, ...}].  -> {held, capped, counts}"""
    an = state.setdefault("anomalies", {})
    if an.get("month") != core.month_key(now):
        an.update({"month": core.month_key(now), "holds": {}})
    holds, held, capped, entries = an.setdefault("holds", {}), [], [], []
    for a in storms:
        fn = a["fn"]
        if ("lambda:" + fn) in ctx.ledger or ctx.exempt(fn):
            continue
        found = lv.lambda_discover(ctx, "ANOM", [fn])
        if not found:                                                # not an engine, or already off
            continue
        if enforce:
            holds[fn] = int(holds.get(fn, 0)) + 1
        extra = {"anomaly": dict(a, kind=what), "hold_no": int(holds.get(fn, 0))}
        if int(holds.get(fn, 0)) >= int(cfg["anom_max_holds_month"]) or float(a.get("usd") or 0.0) >= cfg["anom_perm_usd"]:
            capped.append(fn)
            extra.update(stage="CAP", capped_at=now.isoformat(), capped_from="ANOM", reason=what)
        else:
            held.append(fn)
            extra["release_after"] = (now + timedelta(hours=cfg["anom_cooldown_h"])).isoformat()
        entries += [dict(x, **extra) for x in found]
    counts = apply_entries(ctx, entries, enforce, now) if entries else {}
    if entries:
        notify("JustHodl %s: %s" % (what, ", ".join((held + capped)[:3])), [
            "%s: %s %s." % (what, ", ".join(held + capped), "held" if enforce else "would be held (monitor)")] + lines + [
            "Held engines come back by themselves after %.0f h; the third hold in a month stays off until release_cap. Release one early: "
            "{\"action\":\"release_anomaly\",\"function\":F}. Runbook: docs/ops/SPEND_GOVERNOR.md." % cfg["anom_cooldown_h"]],
            "enforce" if enforce else "monitor")
        record_event("anomaly", {"trip": [dict(a, kind=what) for a in storms], "held": held, "capped": capped, "counts": counts, "enforce": enforce}, now)
    return {"held": held, "capped": capped, "counts": counts}


def s3_watch(ctx, state, cfg, now, enforce, measured=None):
    """Price what the bucket's access log shows since the last look; hold an engine in a write loop; keep the day's sum for the
    month's figure.  Downloads are measured and booked here and stopped by the backstop outside AWS, which may close the bucket."""
    st = state.setdefault("s3_live", {})
    last = core.as_utc(st["at"]) if st.get("at") else None
    if measured is None and last is not None and (now - last).total_seconds() < cfg["s3_live_interval_h"] * 3600 - 300:
        return {"ran": False, "reason": "not due"}
    since = max(last or now - timedelta(hours=1), now - timedelta(hours=3))
    if measured is None:
        budget = min(75.0, ctx.time_left() - 420)
        if budget < 25:
            return {"ran": False, "reason": "no time left in this run"}
        measured = sl.measure(client("s3"), LIVE_BUCKET, since, now, ACCOUNT, REGION, k=int(cfg["s3_live_logs"]), budget_s=budget)
    st["last"] = {k: v for k, v in measured.items() if k != "top_ips"}
    if not measured.get("ok"):
        st["misses"] = int(st.get("misses") or 0) + 1
        ctx.log("bucket watch: %s" % measured.get("reason"))
        return {"ran": False, "reason": measured.get("reason")}
    st["misses"], st["at"] = 0, now.isoformat()                 # a look that failed is made up for by the next one (up to 3 h back)
    days = st.setdefault("days", {})
    today = days.setdefault(now.date().isoformat(), {"requests": 0.0, "out": 0.0, "gb": 0.0})
    for key, field in (("requests", "usd_requests"), ("out", "usd_out"), ("gb", "gb_out")):
        today[key] = round(today[key] + float(measured.get(field) or 0.0), 4)
    for old in sorted(days)[:-35]:
        del days[old]
    engines = {x["name"]: x["usd"] for x in measured["who"] if x["kind"] == "role"}
    trip, st["suspects"] = sl.strikes(engines, cfg["s3_writer_usd_h"], cfg["s3_writer_usd_hard"], measured["hours"], st.get("suspects"), now)
    out = {"ran": True, "usd_requests": measured["usd_requests"], "gb_out": measured["gb_out"], "suspects": sorted(st["suspects"]), "trip": trip}
    rows = {x["name"]: x for x in measured["who"]}
    if trip:
        out.update(hold_storms(ctx, state, cfg, now, enforce, [dict(rows[n], fn=n) for n in trip], "bucket write storm",
                               ["  %-44s %s writes and %s reads, $%.2f in %.1f h" % (n, "{:,}".format(rows[n]["writes"]), "{:,}".format(rows[n]["reads"]),
                                                                                     rows[n]["usd"], measured["hours"]) for n in trip]))
    users = [x for x in measured["who"] if x["kind"] != "role" and x["usd"] >= cfg["s3_user_usd_hard"]]
    if users and st.get("user_day") != now.date().isoformat():
        st["user_day"] = now.date().isoformat()
        notify("JustHodl bucket: a workflow is writing fast", ["  %s: %s writes, $%.2f in %.1f h (not an engine, nothing held)" % (
            x["name"], "{:,}".format(x["writes"]), x["usd"], measured["hours"]) for x in users], "enforce" if enforce else "monitor")
    return out


def metered_days(state):
    """{day: USD} that the hourly meters saw: Lambda time (CloudWatch) and the bucket's requests and downloads (access log)."""
    out = {d: sum(float(v[1]) for v in fns.values()) for d, fns in ((state.get("meter") or {}).get("daily") or {}).items()}
    for d, v in ((state.get("s3_live") or {}).get("days") or {}).items():
        out[d] = out.get(d, 0.0) + float(v.get("requests") or 0.0) + float(v.get("out") or 0.0)
    return out


def logs_fuse(ctx, state, cfg, now, enforce, alarm):
    """The log-ingestion alarm names no engine: read last hour's bytes per engine log and hold the ones that flood ($0.50 a GB)."""
    names = [f["name"] for f in lv.list_functions(ctx)]
    end = now.replace(second=0, microsecond=0)
    got = {}
    for i in range(0, len(names), 500):
        chunk = names[i:i + 500]
        r = client("cloudwatch").get_metric_data(StartTime=end - timedelta(hours=1), EndTime=end, MetricDataQueries=[
            {"Id": "l%d" % j, "ReturnData": True, "MetricStat": {"Metric": {"Namespace": "AWS/Logs", "MetricName": "IncomingBytes", "Dimensions": [
                {"Name": "LogGroupName", "Value": "/aws/lambda/" + fn}]}, "Period": 3600, "Stat": "Sum"}} for j, fn in enumerate(chunk)])
        for x in r["MetricDataResults"]:
            got[chunk[int(x["Id"][1:])]] = sum(x.get("Values") or []) / 1024.0 ** 3
    total = sum(got.values())
    storms = [{"fn": fn, "gb": round(gb, 2), "usd": round(gb * 0.5, 2)} for fn, gb in sorted(got.items(), key=lambda kv: -kv[1])
              if gb >= cfg["logs_fuse_gb"] and gb >= cfg["logs_fuse_share"] * total][:5]
    out = {"checked": True, "alarm": alarm.get("AlarmName"), "gb": round(total, 2), "storms": [a["fn"] for a in storms]}
    if storms:
        out.update(hold_storms(ctx, state, cfg, now, enforce, storms, "log flood", ["  %-44s %.2f GB of log in the last hour" % (a["fn"], a["gb"]) for a in storms]))
    return out


# ------------------------------------------------------------------ v1.5.0: storage fuse (the bucket itself) --
def read_bucket_days(bucket, now):
    """Free daily S3 metrics for the last 6 days -> {day: {gb, objects}} (every storage type summed)."""
    cw = client("cloudwatch")
    types = []
    for page in cw.get_paginator("list_metrics").paginate(Namespace="AWS/S3", MetricName="BucketSizeBytes",
                                                         Dimensions=[{"Name": "BucketName", "Value": bucket}]):
        for m in page.get("Metrics", []):
            st = next((d["Value"] for d in m.get("Dimensions", []) if d["Name"] == "StorageType"), None)
            if st and st not in types:
                types.append(st)
    queries = [{"Id": "s%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/S3", "MetricName": "BucketSizeBytes",
                "Dimensions": [{"Name": "BucketName", "Value": bucket}, {"Name": "StorageType", "Value": st}]},
                "Period": 86400, "Stat": "Average"}, "ReturnData": True} for i, st in enumerate(types)]
    queries.append({"Id": "objects", "MetricStat": {"Metric": {"Namespace": "AWS/S3", "MetricName": "NumberOfObjects",
                    "Dimensions": [{"Name": "BucketName", "Value": bucket}, {"Name": "StorageType", "Value": "AllStorageTypes"}]},
                    "Period": 86400, "Stat": "Average"}, "ReturnData": True})
    res = cw.get_metric_data(MetricDataQueries=queries, StartTime=now - timedelta(days=6), EndTime=now, ScanBy="TimestampAscending")
    points = []
    for r in res.get("MetricDataResults", []):
        stype = "NumberOfObjects" if r["Id"] == "objects" else types[int(r["Id"][1:])]
        for ts, v in zip(r.get("Timestamps", []), r.get("Values", [])):
            points.append((sf.utc_day(ts), stype, v))
    return sf.storage_days(points), sf.coverage(points)


def service_spend(now):
    """Cost Explorer by SERVICE for the last 3 days ($0.01) -> {day: {service: usd}}."""
    groups = {}
    for r in _ce_pages(TimePeriod={"Start": (now - timedelta(days=3)).date().isoformat(), "End": now.date().isoformat()},
                       Granularity="DAILY", Metrics=["UnblendedCost"], GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}]):
        for t in r["ResultsByTime"]:
            groups[t["TimePeriod"]["Start"]] = [(g["Keys"][0], g["Metrics"]["UnblendedCost"]["Amount"]) for g in t.get("Groups", [])]
    return sf.service_usd_by_day(groups)


def storage_writers(ctx, state, cfg, a, n, budget_s=None):
    """v1.7.0 (Khalid, 2026-12-24): the engines that filled the bucket on the assessed day, from its access log.
    -> {names, how, basis, seen, note}.  how: "written" (measured; names may be empty when no engine did it) or "cost"
    (the day could not be measured: the most expensive engine, the rule until v1.6.1)."""
    day, mt = a["day"], state.get("meter") or {}
    exempt = {fn for fn in mt.get("mtd", {}) if ctx.exempt(fn)} | {SELF}
    held = {e["id"] for e in ctx.ledger.values() if e.get("lever") == "lambda" and e.get("stage") in ("CAP", "FUSE", "ANOM")}
    budget = min(float(budget_s or cfg["storage_writers_budget_s"]), ctx.time_left() - 330)      # the holds below need 240 s left
    if budget >= 60:
        m = sw.measure(client("s3"), LIVE_BUCKET, day, ACCOUNT, REGION, k=int(cfg["storage_writers_logs"]), budget_s=budget)
    else:
        m = {"ok": False, "reason": "no time left in this run"}
    if m["ok"]:
        basis = sw.basis_of(a, cfg)
        names = [x["writer"] for x in m["writers"] if x["kind"] == "role"]
        snap, errs = lv.lambda_snapshot(ctx, names)
        if not errs and (snap or not names):
            exempt |= {fn for fn in names if ctx.exempt(fn)}
            held |= {fn for fn, r in snap.items() if r == 0}
            picks, seen = sw.choose(m, basis, set(snap), exempt, held, n, float(cfg["storage_writer_min_share"]))
            return {"names": picks, "how": "written", "basis": basis, "seen": seen, "note": None,
                    "read": {k: m.get(k) for k in ("log_files", "parts", "read", "total_files", "total_gb", "secs")}}
        m["reason"] = "the engines behind the writers could not be read (%s)" % ", ".join(sorted(set(errs.values())) or ["none answered"])
    ctx.log("storage writers: %s" % m["reason"])
    return {"names": sf.pick_writers(mt.get("daily"), day, exempt, held, n), "how": "cost", "basis": None, "seen": [], "note": m["reason"]}


def writer_lines(w):
    if w["how"] == "cost":
        return ["Who wrote the files could not be measured (%s), so the most expensive engine of the day is used instead." % w["note"]]
    top = [x for x in w["seen"] if x["share"] >= 0.03][:5]
    return ["Who wrote the day's new files (from the access log): " + "; ".join(sw.sentence(x, w["basis"]) for x in top)] if top else []


def storage_check(ctx, state, cfg, now, enforce, force=False, dry=False):
    """Once a day: growth of the live bucket -> warn / trip (hold the engine that wrote it) / second strike (suspend versioning);
    yesterday's S3 cost line.  `dry` evaluates and reports without recording the day or acting."""
    st = state.setdefault("storage", {})
    if not force and not sf.due(st, now, int(cfg["storage_after_hour"])):
        return {"ran": False, "reason": "not due"}
    days, cov = read_bucket_days(LIVE_BUCKET, now)
    yday = (now - timedelta(days=1)).date().isoformat()
    partial = sf.partial_reason(cov, yday)          # v1.5.2: a half-landed day is not assessed (it read as -864 GB)
    if partial and not force:
        st["attempts"] = int(st.get("attempts") or 0) + 1
        return {"ran": False, "reason": partial, "days": sorted(days)}
    a = sf.assess(days, cfg, st)
    out = {"ran": True, "bucket": LIVE_BUCKET, "assessment": a, "enforce": enforce and not dry}
    if dry:
        return out
    hist = st.setdefault("days", {})
    hist.update({d: v for d, v in days.items()})
    for old in sorted(hist)[:-30]:
        del hist[old]
    st.update({"day": now.date().isoformat(), "attempts": 0, "last": a})
    level, day = a.get("level"), a.get("day")
    if level:
        st.setdefault("warn_days", [])
        if day not in st["warn_days"]:
            st["warn_days"].append(day)
        del st["warn_days"][:-60]
    held = []
    if level == "warn":
        w = storage_writers(ctx, state, cfg, a, 1)           # names the writer a day before anything would be held
        notify("JustHodl storage: %s grew %+.0f GB (%+.1f%%) on %s" % (LIVE_BUCKET, a["delta_gb"], a["delta_pct"], day),
               ["%s: now %.0f GB, %d objects. Nothing held; a second day of growth like this holds the engine that wrote it." % (
                   a["reason"], a["gb"], a["objects"])] + writer_lines(w) + ["Runbook: docs/ops/SPEND_GOVERNOR.md (storage fuse)."], "enforce" if enforce else "monitor")
        record_event("storage-growth", dict(a, bucket=LIVE_BUCKET, writers=w), now)
        out["writers"] = w
    elif level in ("trip", "second"):
        st.setdefault("trip_days", [])
        if day not in st["trip_days"]:
            st["trip_days"].append(day)
        del st["trip_days"][:-60]
        n = 3 if level == "second" else int(cfg["storage_hold_top"])
        w = storage_writers(ctx, state, cfg, a, n)
        writers = w["names"]
        entries = [dict(x, storage_fuse=True, reason="storage fuse %s on %s: %s" % (level, day, a["reason"]))
                   for x in lv.lambda_discover(ctx, "CAP", writers)] if writers else []
        counts = apply_entries(ctx, entries, enforce, now) if entries else {}
        held = [e["id"] for e in entries]
        versioning = None
        if level == "second":
            versioning = suspend_versioning(st, now, enforce)
        lines = ["%s: %s" % ("STORAGE FUSE" if enforce else "[monitor] storage fuse", a["reason"]),
                 "%s: now %.0f GB, %d objects." % (LIVE_BUCKET, a["gb"], a["objects"]),
                 "Engines %s under CAP (manual release_cap): %s" % ("held" if enforce else "that would be held", ", ".join(held) or "none, no engine wrote enough of it")]
        lines += writer_lines(w)
        if level == "second":
            lines.append("Second strike: bucket versioning %s (existing data and versions untouched; {\"action\":\"storage_restore\"} re-enables it)." % (
                "SUSPENDED" if (versioning or {}).get("suspended") else "would be suspended"))
        lines.append("Runbook: docs/ops/SPEND_GOVERNOR.md (storage fuse).")
        notify("JustHodl STORAGE FUSE: %s %+.0f GB" % (LIVE_BUCKET, a["delta_gb"]), lines, "enforce" if enforce else "monitor")
        record_event("storage-fuse" if level == "trip" else "storage-fuse-versioning",
                     dict(a, bucket=LIVE_BUCKET, held=held, counts=counts, versioning=versioning, enforce=enforce, writers=w), now)
        out.update({"held": held, "counts": counts, "versioning": versioning, "writers": w})
    try:
        svc = service_spend(now)
        st.setdefault("svc_usd", {}).update(svc)
        for old in sorted(st["svc_usd"])[:-14]:
            del st["svc_usd"][old]
        st["s3_usd"] = {d: v.get(sf.S3_SERVICE, 0.0) for d, v in st["svc_usd"].items()}
        row = svc.get(yday) or {}
        out["s3_usd_yesterday"] = row.get(sf.S3_SERVICE, 0.0)
        over = sf.service_breaches(row, cfg)
        out["services_over_line"] = [(s, u, l) for s, u, l in over]
        if over and st.get("svc_spend_day") != now.date().isoformat():
            st["svc_spend_day"] = now.date().isoformat()
            notify("JustHodl service spend on %s: %s" % (yday, ", ".join("%s $%.2f (line $%.0f)" % x for x in over[:4])),
                   ["Every service over its daily line yesterday: %s" % json.dumps(over),
                    "All services yesterday: %s" % json.dumps(dict(sorted(row.items(), key=lambda kv: -kv[1])[:10])),
                    "Lines: control.json thresholds svc_alert_<service>; runbook docs/ops/SPEND_GOVERNOR.md."], "enforce" if enforce else "monitor")
            record_event("service-spend", {"day": yday, "over": over, "services": row}, now)
    except Exception as e:  # noqa: BLE001 - the cost line is informational
        ctx.log("service spend read failed: %s" % lv.err_code(e))
        out["svc_usd_error"] = lv.err_code(e)
    return out


def suspend_versioning(st, now, enforce):
    s3 = client("s3")
    before = s3.get_bucket_versioning(Bucket=LIVE_BUCKET).get("Status")
    rec = {"before": before, "at": now.isoformat(), "suspended": False}
    if enforce and before == "Enabled":
        s3.put_bucket_versioning(Bucket=LIVE_BUCKET, VersioningConfiguration={"Status": "Suspended"})
        rec["suspended"] = s3.get_bucket_versioning(Bucket=LIVE_BUCKET).get("Status") == "Suspended"
    st["versioning"] = rec
    return rec


def action_storage_restore(event, context):
    """Re-enable versioning after a second-strike suspension: {"action":"storage_restore","confirm":"versioning"}."""
    if event.get("confirm") != "versioning":
        return {"error": "pass confirm: versioning"}
    now = now_utc()
    state = s3_get_json("state.json", None) or new_state(now)
    st = state.setdefault("storage", {})
    s3 = client("s3")
    before = s3.get_bucket_versioning(Bucket=LIVE_BUCKET).get("Status")
    if before != "Enabled":
        s3.put_bucket_versioning(Bucket=LIVE_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    after = s3.get_bucket_versioning(Bucket=LIVE_BUCKET).get("Status")
    st["versioning"] = {"restored_at": now.isoformat(), "before": before, "after": after, "suspended": False}
    s3_put_json("state.json", state)
    record_event("storage-restore", {"before": before, "after": after, "reason": event.get("reason")}, now)
    return {"before": before, "after": after}


def action_storage_check(event, context):
    """Run the storage check now: {"action":"storage_check"} (dry: evaluate and report only, default true)."""
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    dry = event.get("dry", True) not in (False, "false", 0)
    out = storage_check(ctx, state, cfg, now, control.get("mode") == "enforce", force=True, dry=dry)
    if not dry:
        s3_put_json("state.json", state)
    return out


def action_storage_writers(event, context):
    """Read-only: who filled the bucket on a day and which engine a trip would hold:
    {"action":"storage_writers","day":"YYYY-MM-DD","n":1}.  Holds nothing, records nothing."""
    now = now_utc()
    day = event.get("day") or (now - timedelta(days=1)).date().isoformat()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    cfg = core.merged_cfg(control.get("thresholds"))
    days = ((state.get("storage") or {}).get("days")) or {}
    prev = (datetime.strptime(day, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    a = sf.assess({d: days[d] for d in (prev, day) if d in days}, cfg, {})
    a = dict(a, day=day)
    w = storage_writers(ctx, state, cfg, a, int(event.get("n") or 1))
    return dict(w, day=day, assessment=a, cost_rule=sf.pick_writers((state.get("meter") or {}).get("daily"), day, {SELF}, set(), 3), logs=ctx.logs[-5:])


def action_storage_selftest(event, context):
    """Pure-logic scenarios through storage_fuse.assess plus the live read path (metrics + versioning status)."""
    cfg = core.merged_cfg((load_control() or {}).get("thresholds"))
    base = {"2026-10-18": {"gb": 1000.0, "objects": 4000000}}
    scen = {
        "quiet": dict(base, **{"2026-10-19": {"gb": 1010.0, "objects": 4040000}}),
        "warn": dict(base, **{"2026-10-19": {"gb": 1000.0 + cfg["storage_warn_gb"], "objects": 4000000}}),
        "trip": dict(base, **{"2026-10-19": {"gb": 1000.0 + cfg["storage_trip_gb"], "objects": 4000000}}),
        "objects": dict(base, **{"2026-10-19": {"gb": 1000.0, "objects": 4000000 + int(cfg["storage_objects_trip"])}}),
    }
    got = {k: sf.assess(v, cfg, {}).get("level") for k, v in scen.items()}
    got["two_warns"] = sf.assess(scen["warn"], cfg, {"warn_days": ["2026-10-18"]}).get("level")
    got["second"] = sf.assess(scen["trip"], cfg, {"trip_days": ["2026-10-18"]}).get("level")
    want = {"quiet": None, "warn": "warn", "trip": "trip", "objects": "trip", "two_warns": "trip", "second": "second"}
    now = now_utc()
    live = {}
    try:
        days, cov = read_bucket_days(LIVE_BUCKET, now)
        live["days"] = {d: v for d, v in sorted(days.items())}
        live["partial"] = {d: sf.partial_reason(cov, d) for d in sorted(days) if sf.partial_reason(cov, d)}
        live["versioning"] = client("s3").get_bucket_versioning(Bucket=LIVE_BUCKET).get("Status")
    except Exception as e:  # noqa: BLE001
        live["error"] = lv.err_code(e)
    return {"ok": got == want and "error" not in live, "scenarios": got, "expected": want, "live": live, "writers_log": sw.reachable(client("s3"), LIVE_BUCKET),
            "version": core.VERSION}


def month_rollover(ctx, state, now, mode):
    old = state.get("month")
    record_event("month-close", {"month": old, "stage": state.get("stage"), "ledger_size": len(ctx.ledger),
                                 "alerts": state.get("alerts")}, now)
    counts, _ = restore_entries(ctx, lambda e: e.get("stage") in ("BRAKE", "FREEZE"), now)
    held = [e["id"] for e in ctx.ledger.values() if e.get("stage") == "FUSE"]
    prev_stage = state.get("stage")
    state.update({"month": core.month_key(now), "stage": "NORMAL", "stage_since": now.isoformat(), "cap_at_stage": None, "brake_step": 0,
                  "alerts": {}, "suppress_until": None, "observations": []})
    if prev_stage != "NORMAL" or counts:
        notify("JustHodl spend governor: new month, %s lifted" % (prev_stage or "NORMAL"),
               ["Month %s closed at stage %s. Restored: %s." % (old, prev_stage, json.dumps(counts)),
                "Still held by the runaway fuse: %s" % (", ".join(held) or "nothing")], mode)
    return counts


def stage_message(stage, reason, th, counts, ctx, state):
    lines = ["%s: %s" % (stage, reason),
             "Cap $%.0f | MTD $%.2f | brake line $%.2f | freeze line $%.2f | %.1f days left" % (
                 th["cap"], th["mtd"], th["brake_at"], th["freeze_at"], th["days_left"]),
             "Actions: %s" % json.dumps(counts),
             "Auto-restores on the 1st (UTC). To release now: raise the AWS Budget amount, or invoke "
             "justhodl-spend-governor {\"action\":\"restore\",\"suppress_hours\":24}."]
    by_lever = {}
    for e in ctx.ledger.values():
        by_lever[e["lever"]] = by_lever.get(e["lever"], 0) + 1
    lines.append("Held now: %s" % json.dumps(by_lever))
    capped = sorted(e["id"] for e in ctx.ledger.values() if e.get("stage") == "CAP")
    if capped:
        lines.append("Held by the $-per-month engine cap (manual release only): %s" % ", ".join(capped))
    return lines


def tick(event, context, trigger):
    now = now_utc()
    control = load_control()
    mode = "enforce" if control.get("mode") == "enforce" else "monitor"
    enforce = mode == "enforce"
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    out = {"trigger": trigger, "mode": mode, "version": core.VERSION}

    if state.get("month") != core.month_key(now):
        out["rollover"] = month_rollover(ctx, state, now, mode)

    limit, b_actual, b_forecast = read_budget()
    try:
        ce = refresh_ce(state, now)
    except Exception as e:  # noqa: BLE001 - Budgets alone is enough to enforce
        ctx.log("cost explorer unavailable: %s" % lv.err_code(e))
        ce = state.get("ce") or {}
    cap, cap_src = core.effective_cap(limit, control, now)
    baseline, b_src = core.baseline_from_daily(ce.get("daily") or {}, now.date(), cfg)
    residual, r_src = core.residual_from_usage(ce.get("persistent_by_day") or {}, now.date(), cfg)
    mtd, sources = month_to_date(ctx, b_actual, ce, now, baseline, cfg)
    th = core.thresholds(cap, mtd, now, baseline, residual, cfg)
    th.update({"cap_source": cap_src, "baseline_source": b_src, "residual_source": r_src,
               "budget_limit": limit, "budget_forecast": b_forecast, "sources": sources})
    obs = state.setdefault("observations", [])
    obs.append([now.isoformat(), round(mtd, 2)])
    del obs[:-72]

    rates = None
    try:
        if state.get("stage") == "FREEZE":
            out["meter"] = {"ran": False, "reason": "frozen - nothing can run"}
        else:
            mt = meter(ctx, state, cfg, now)
            out["meter"] = {k: v for k, v in mt.items() if k not in ("rate", "window")}
            rates = mt["rate"] if mt.get("ran") and 0 < mt.get("window_h", 0) <= 3 else None
            out["caps"] = engine_caps(ctx, state, cfg, now, enforce)
            if mt.get("window") and 0 < mt.get("window_h", 0) <= 3:
                w = dict(mt["window"], hours=mt["window_h"])
                out["anomalies"] = anomaly_sentinel(ctx, state, cfg, now, enforce, w)
            out["anomaly_releases"] = anomaly_releases(ctx, state, now)
    except Exception as e:  # noqa: BLE001 - the monthly cap path must run even if metrics are unreadable
        ctx.log("meter / engine caps failed: %s" % lv.err_code(e))
        out["meter"] = {"error": lv.err_code(e)}

    try:
        if state.get("stage") == "FREEZE":
            out["fuse"] = {"checked": False, "reason": "frozen - nothing can run"}  # saves the metric reads
        else:
            out["fuse"] = check_fuse(ctx, state, cfg, baseline, now, enforce, costs=rates)
    except Exception as e:  # noqa: BLE001 - the cap path must run even if metrics are unreadable
        ctx.log("fuse check failed: %s" % lv.err_code(e))
        out["fuse"] = {"error": lv.err_code(e)}

    try:
        out["s3_live"] = s3_watch(ctx, state, cfg, now, enforce)
    except Exception as e:  # noqa: BLE001 - the cap path must run even if the log is unreadable
        ctx.log("bucket watch failed: %s" % lv.err_code(e))
        out["s3_live"] = {"error": lv.err_code(e)}
    # the month's figure again, now with what this tick's meters saw and the bill has not (v1.8.0)
    mtd, sources = month_to_date(None, b_actual, ce, now, baseline, cfg, metered_days(state))
    th = dict(th, **core.thresholds(cap, mtd, now, baseline, residual, cfg))
    th["sources"] = sources
    obs[-1][1] = round(mtd, 2)

    try:
        out["guardrails"] = guardrail_check(ctx, state, now, mode)
    except Exception as e:  # noqa: BLE001 - a monitoring read must never block the cap path
        ctx.log("guardrail check failed: %s" % lv.err_code(e))

    try:
        if (state.get("cadence") or {}).get("day") != now.date().isoformat():
            out["cadence"] = cadence_check(ctx, state, now, mode)
    except Exception as e:  # noqa: BLE001 - the daily sentinel must never block the cap path
        ctx.log("cadence sentinel failed: %s" % lv.err_code(e))
        out["cadence"] = {"error": lv.err_code(e)}
    try:
        out["egress"] = egress_check(state, ce, now, cfg, mode)
    except Exception as e:  # noqa: BLE001
        ctx.log("egress check failed: %s" % lv.err_code(e))
    try:
        out["storage"] = storage_check(ctx, state, cfg, now, enforce)
    except Exception as e:  # noqa: BLE001 - the daily storage fuse must never block the cap path
        ctx.log("storage fuse failed: %s" % lv.err_code(e))
        out["storage"] = {"error": lv.err_code(e)}
    try:
        out["trigger_breaches"] = sweep_breaches(ctx, state, now, enforce)
    except Exception as e:  # noqa: BLE001 - the sweep must never block the cap path
        ctx.log("trigger breach sweep failed: %s" % lv.err_code(e))
        out["trigger_breaches"] = {"error": lv.err_code(e)}

    sup = state.get("suppress_until")
    suppressed = bool(sup) and core.as_utc(sup) > now
    cur = state.get("stage", "NORMAL")
    nxt, reason = core.decide(cur, mtd, th, state.get("cap_at_stage"), cfg, suppressed)
    out.update({"stage_before": cur, "decision": nxt, "reason": reason, "thresholds": th})

    step = max(core.brake_step(mtd, th), 1) if nxt == "BRAKE" else 0
    deeper = nxt == cur == "BRAKE" and enforce and step > int(state.get("brake_step") or 3)      # 3: held whole by a version before 1.9.0
    if core.LEVEL[nxt] > core.LEVEL[cur] or deeper:
        entries = discover_stage(ctx, nxt, cfg, step=step)
        counts = apply_entries(ctx, entries, enforce, now)
        out["applied"] = counts
        if deeper:
            reason = "step %d of 3: MTD $%.2f >= $%.2f (cap $%.2f)" % (step, mtd, th["steps"][step - 1], cap)
        if enforce:
            state.update({"stage": nxt, "stage_since": now.isoformat(), "cap_at_stage": cap, "brake_step": step})
        prev_plan = state.get("plan") or {}
        fresh = enforce or prev_plan.get("stage") != nxt or prev_plan.get("day") != now.date().isoformat()
        if not enforce:
            state["plan"] = {"stage": nxt, "at": now.isoformat(), "day": now.date().isoformat(), "counts": counts,
                             "sample": [e["key"] for e in entries[:40]]}
        if fresh:
            notify("JustHodl spend governor: %s%s (MTD $%.0f of $%.0f)" % (nxt, " step %d of 3" % step if step else "", mtd, cap),
                   stage_message(nxt, reason, th, counts, ctx, state), mode)
            record_event("escalate-" + nxt.lower(), {"reason": reason, "thresholds": th, "counts": counts, "mode": mode}, now)
    elif core.LEVEL[nxt] < core.LEVEL[cur]:
        drop = ("FREEZE",) if nxt == "BRAKE" else ("BRAKE", "FREEZE")
        counts, _ = restore_entries(ctx, lambda e: e.get("stage") in drop, now)
        state.update({"stage": nxt, "stage_since": now.isoformat(), "cap_at_stage": cap if nxt != "NORMAL" else None, "brake_step": step})
        if nxt == "BRAKE":                                             # out of a freeze: only what this step pauses stays off
            out["applied"] = apply_entries(ctx, discover_stage(ctx, nxt, cfg, step=step), True, now)
        out["restored"] = counts
        notify("JustHodl spend governor: %s -> %s" % (cur, nxt), stage_message(nxt, reason, th, counts, ctx, state), mode)
        record_event("deescalate-" + nxt.lower(), {"reason": reason, "thresholds": th, "counts": counts}, now)
    elif cur in ("BRAKE", "FREEZE") and enforce:
        new = apply_entries(ctx, discover_stage(ctx, cur, cfg, include_lambda=(cur == "FREEZE")), True, now)
        out["drift"] = {"new": new, "reapplied": enforce_drift(ctx, cur, now)}
    elif cur == "NORMAL":
        leftovers = [e for e in ctx.ledger.values() if e.get("stage") in ("BRAKE", "FREEZE")]
        if leftovers:  # a restore that failed earlier: keep trying
            out["restore_retry"], _ = restore_entries(ctx, lambda e: e.get("stage") in ("BRAKE", "FREEZE"), now)
        if enforce and any(e.get("stage") in ("FUSE", "CAP", "ANOM") for e in ctx.ledger.values()):
            out["drift"] = {"reapplied": enforce_drift(ctx, cur, now)}     # a held engine someone un-throttled by hand

    today = now.date().isoformat()
    alerts = state.setdefault("alerts", {})
    if state.get("stage") == "NORMAL" and th["projected_eom"] > cap and alerts.get("projection_day") != today:
        alerts["projection_day"] = today
        notify("JustHodl spend: on pace for $%.0f (cap $%.0f)" % (th["projected_eom"], cap),
               ["Month-to-date $%.2f; at the normal ~$%.0f/day the month lands near $%.0f." % (mtd, baseline, th["projected_eom"]),
                "Background engines are paused at $%.2f, ordinary ones at $%.2f, charts, picks and daily pages at $%.2f; everything stops at $%.2f." % (
                    *th["steps"], th["freeze_at"])], mode)
    if th["cap_at_risk_even_frozen"] and alerts.get("risk_day") != today:
        alerts["risk_day"] = today
        notify("JustHodl spend: cap $%.0f at risk even if frozen" % cap,
               ["Residual spend (storage, site traffic, alarms) ~$%.2f/day x %.1f days would land the month at $%.0f." % (
                   residual, th["days_left"], th["frozen_eom"])], mode)

    state.update({"version": core.VERSION, "updated_at": now.isoformat(), "last": {
        "mtd": round(mtd, 2), "decision": nxt, "reason": reason, "thresholds": th, "mode": mode, "logs": ctx.logs[-30:]}})
    released = [e for e in state.get("released", [])][-300:]
    state["released"] = released
    s3_put_json("state.json", state)
    put_metrics(mtd, state.get("stage"))
    out["stage"] = state.get("stage")
    out["ledger_size"] = len(ctx.ledger)
    out["logs"] = ctx.logs[-20:]
    return out


def action_status(event, context):
    now = now_utc()
    control = load_control()
    cfg = core.merged_cfg(control.get("thresholds"))
    state = s3_get_json("state.json", None) or new_state(now)
    limit, b_actual, b_forecast = read_budget()
    ce = state.get("ce") or {}
    if event.get("refresh"):
        ce = refresh_ce(state, now, force=True)
    cap, cap_src = core.effective_cap(limit, control, now)
    baseline, _ = core.baseline_from_daily(ce.get("daily") or {}, now.date(), cfg)
    residual, _ = core.residual_from_usage(ce.get("persistent_by_day") or {}, now.date(), cfg)
    mtd, sources = month_to_date(None, b_actual, ce, now, baseline, cfg)
    th = core.thresholds(cap, mtd, now, baseline, residual, cfg)
    th["sources"] = sources
    by_stage = {}
    for e in (state.get("ledger") or {}).values():
        k = "%s/%s" % (e.get("stage"), e.get("lever"))
        by_stage[k] = by_stage.get(k, 0) + 1
    return {"version": core.VERSION, "mode": control.get("mode"), "stage": state.get("stage"),
            "stage_since": state.get("stage_since"), "cap": cap, "cap_source": cap_src, "budget_limit": limit,
            "budget_actual": b_actual, "budget_forecast": b_forecast, "thresholds": th, "held": by_stage,
            "suppress_until": state.get("suppress_until"), "fuse": state.get("fuse"), "last": state.get("last"),
            "cadence": {k: v for k, v in (state.get("cadence") or {}).items() if k != "fixed"},
            "cadence_fixed": len((state.get("cadence") or {}).get("fixed") or []),
            "engine_cap_usd_month": cfg["engine_cap_usd_month"],
            "capped": sorted(e["id"] for e in (state.get("ledger") or {}).values() if e.get("stage") == "CAP"),
            "anomaly_held": sorted((e["id"], e.get("release_after")) for e in (state.get("ledger") or {}).values() if e.get("stage") == "ANOM"),
            "anomalies": {k: v for k, v in (state.get("anomalies") or {}).items() if k != "last"},
            "meter": {k: v for k, v in (state.get("meter") or {}).items() if k not in ("mtd", "rate")},
            "storage": {k: v for k, v in (state.get("storage") or {}).items() if k in ("day", "last", "versioning", "warn_days", "trip_days", "s3_usd", "svc_usd")}}


def action_plan(event, context):
    stage = event.get("stage", "FREEZE")
    if stage not in ("BRAKE", "FREEZE"):
        return {"error": "stage must be BRAKE or FREEZE"}
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now_utc())
    ctx = Ctx(control, dict(state.get("ledger") or {}), context)
    entries = discover_stage(ctx, stage, core.merged_cfg(control.get("thresholds")), step=int(event.get("step") or 3))
    by_lever = {}
    for e in entries:
        by_lever.setdefault(e["lever"], []).append(e["id"])
    exempt = sorted(f["name"] for f in lv.list_functions(ctx) if ctx.exempt(f["name"]))
    return {"stage": stage, "would_act_on": {k: len(v) for k, v in by_lever.items()},
            "sample": {k: v[:25] for k, v in by_lever.items()}, "exempt": exempt, "logs": ctx.logs}


def action_force(event, context):
    stage = event.get("stage")
    if stage not in ("BRAKE", "FREEZE") or event.get("confirm") != stage:
        return {"error": "force needs stage BRAKE|FREEZE and confirm equal to the stage"}
    now = now_utc()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    cfg = core.merged_cfg(control.get("thresholds"))
    step = min(3, max(1, int(event.get("step") or 3)))
    counts = apply_entries(ctx, discover_stage(ctx, stage, cfg, step=step), True, now)
    limit, _, _ = read_budget()
    cap, _ = core.effective_cap(limit, control, now)
    if core.LEVEL[stage] > core.LEVEL.get(state.get("stage"), 0):
        state.update({"stage": stage, "stage_since": now.isoformat(), "cap_at_stage": cap})
    if state["stage"] == "BRAKE":
        state["brake_step"] = max(step, int(state.get("brake_step") or 0))
    state["suppress_until"] = None
    s3_put_json("state.json", state)
    record_event("force-" + stage.lower(), {"reason": event.get("reason"), "counts": counts}, now)
    notify("JustHodl spend governor: operator %s" % stage, ["Forced %s: %s. Reason: %s" % (
        stage, json.dumps(counts), event.get("reason") or "-")], "enforce")
    return {"stage": state["stage"], "applied": counts, "logs": ctx.logs}


def action_restore(event, context):
    now = now_utc()
    control = load_control()
    state = s3_get_json("state.json", None) or new_state(now)
    ctx = Ctx(control, state.setdefault("ledger", {}), context)
    include_fuse = bool(event.get("include_fuse"))
    stages = ("BRAKE", "FREEZE", "FUSE") if include_fuse else ("BRAKE", "FREEZE")
    only = set(event.get("only_ids") or [])
    counts, done = restore_entries(ctx, lambda e: e.get("stage") in stages and (not only or e["id"] in only), now)
    hours = float(event.get("suppress_hours") or 0)
    still_held = any(e.get("stage") in ("BRAKE", "FREEZE") for e in ctx.ledger.values())
    if not still_held:
        state.update({"stage": "NORMAL", "stage_since": now.isoformat(), "cap_at_stage": None, "brake_step": 0})
    if hours > 0:
        state["suppress_until"] = (now + timedelta(hours=hours)).isoformat()
    state.setdefault("released", []).extend(
        {"key": e["key"], "status": e["status"], "stage": e.get("stage"), "at": now.isoformat()} for e in done)
    s3_put_json("state.json", state)
    record_event("restore", {"counts": counts, "include_fuse": include_fuse, "suppress_hours": hours,
                             "reason": event.get("reason")}, now)
    notify("JustHodl spend governor: restored", ["Operator restore: %s; suppress %.1fh; fuse included: %s" % (
        json.dumps(counts), hours, include_fuse)], "enforce")
    return {"restored": counts, "remaining_in_ledger": len(ctx.ledger), "stage": state.get("stage"),
            "suppress_until": state.get("suppress_until")}


def action_selftest(event, context):
    """Live round trip of the Lambda lever on a canary function only."""
    fn = event.get("function") or CANARY_PREFIX
    if not fn.startswith(CANARY_PREFIX):
        return {"error": "selftest only runs on functions named %s*" % CANARY_PREFIX}
    ctx = Ctx(load_control(), {}, context)
    before = lv.reserved_of(ctx, fn)
    e = lv.entry("lambda", fn, "SELFTEST", {"reserved": before})
    lv.lambda_apply(ctx, e)
    applied = lv.reserved_of(ctx, fn)
    invoke = None
    try:
        r = client("lambda-probe").invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
        invoke = {"status": r.get("StatusCode"), "error": r.get("FunctionError")}
    except ClientError as ex:
        invoke = {"error": lv.err_code(ex)}
    res = lv.lambda_restore(ctx, e)
    after = lv.reserved_of(ctx, fn)
    ok = applied == 0 and invoke.get("error") == "TooManyRequestsException" and res == "restored" and after == before
    return {"ok": ok, "function": fn, "before": before, "applied": applied, "invoke_while_throttled": invoke,
            "restore": res, "after": after}


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    if event.get("Records") and str(event["Records"][0].get("EventSource", "")).lower() == "aws:sns":
        alarm = sns_alarm(event)
        if alarm:
            return alarm_trigger(event, context, alarm)
        return tick(event, context, "budget-sns")
    action = event.get("action", "tick")
    if action == "tick":
        return tick(event, context, "schedule" if event.get("source") != "ops" else "ops")
    if action == "status":
        return action_status(event, context)
    if action == "plan":
        return action_plan(event, context)
    if action == "force":
        return action_force(event, context)
    if action == "restore":
        return action_restore(event, context)
    if action == "selftest":
        return action_selftest(event, context)
    if action == "fast_fuse":  # manual / verification entry point: same path as a runaway alarm
        return alarm_trigger(event, context, {"AlarmName": event.get("alarm") or RUNAWAY_ALARMS[0],
                                              "NewStateValue": "ALARM", "manual": True})
    if action == "cadence_check":
        now = now_utc()
        control = load_control()
        state = s3_get_json("state.json", None) or new_state(now)
        ctx = Ctx(control, state.setdefault("ledger", {}), context)
        res = cadence_check(ctx, state, now, "enforce" if control.get("mode") == "enforce" else "monitor", force=True)
        s3_put_json("state.json", state)
        return dict(res, logs=ctx.logs[-10:])
    if action == "cadence_restore":
        return action_cadence_restore(event, context)
    if action == "caps":
        return action_caps(event, context)
    if action == "meter":                       # forced read (also while frozen): proves the meter path live
        now = now_utc()
        control = load_control()
        state = s3_get_json("state.json", None) or new_state(now)
        ctx = Ctx(control, state.setdefault("ledger", {}), context)
        res = meter(ctx, state, core.merged_cfg(control.get("thresholds")), now, force=True)
        s3_put_json("state.json", state)
        m = state.get("meter") or {}
        return {"ran": res.get("ran"), "window_h": res.get("window_h"), "reconciled": res.get("reconciled"),
                "active": m.get("active"), "reads": m.get("reads"), "fleet_usd_day": round(sum((m.get("rate") or {}).values()), 3),
                "month_to_date_top": sorted(((m.get("mtd") or {}).items()), key=lambda kv: -kv[1])[:10], "logs": ctx.logs[-5:]}
    if action == "release_cap":
        return action_release_cap(event, context)
    if action == "hold":
        return action_hold(event, context)
    if action == "trigger_breach":
        return action_trigger_breach(event, context)
    if action == "release_anomaly":
        return action_release_anomaly(event, context)
    if action == "anomaly_selftest":
        return action_anomaly_selftest(event, context)
    if action == "cap_selftest":
        return action_cap_selftest(event, context)
    if action == "s3_watch":                    # a look at the bucket's log now; holds nothing, records nothing
        now = now_utc()
        cfg = core.merged_cfg(load_control().get("thresholds"))
        return sl.measure(client("s3"), LIVE_BUCKET, now - timedelta(hours=float(event.get("hours") or 1)), now, ACCOUNT, REGION,
                          k=int(event.get("logs") or cfg["s3_live_logs"]), budget_s=120)
    if action == "logs_check":                  # same path as the log-ingestion alarm
        return alarm_trigger(event, context, {"AlarmName": LOGS_ALARM, "NewStateValue": "ALARM", "manual": True})
    if action == "storm_selftest":
        return action_storm_selftest(event, context)
    if action == "storage_check":
        return action_storage_check(event, context)
    if action == "storage_writers":
        return action_storage_writers(event, context)
    if action == "storage_restore":
        return action_storage_restore(event, context)
    if action == "storage_selftest":
        return action_storage_selftest(event, context)
    if action == "fuse_check":
        now = now_utc()
        control = load_control()
        state = s3_get_json("state.json", None) or new_state(now)
        ctx = Ctx(control, state.setdefault("ledger", {}), context)
        cfg = core.merged_cfg(control.get("thresholds"))
        baseline, _ = core.baseline_from_daily((state.get("ce") or {}).get("daily") or {}, now.date(), cfg)
        res = check_fuse(ctx, state, cfg, baseline, now, control.get("mode") == "enforce", force=True)
        s3_put_json("state.json", state)
        return res
    return {"error": "unknown action %s" % action}
