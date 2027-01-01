"""Dependency-free tests for justhodl-spend-governor (deploy gate). Never contacts AWS.

Pure decision logic (governor_core) plus full handler flows against in-memory fake AWS clients:
freeze -> exact restore, a human change made during a freeze wins, month rollover, the runaway fuse,
monitor mode, release on a cap raise, the canary selftest, and the Budgets SNS trigger.
"""
import json
import os
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-spend-governor"

try:  # real botocore on the deploy runner; stubs anywhere else
    from botocore.exceptions import ClientError  # noqa: F401
except Exception:  # noqa: BLE001
    class ClientError(Exception):
        def __init__(self, response, op):
            super().__init__(op)
            self.response = response
    exc = types.ModuleType("botocore.exceptions")
    exc.ClientError = ClientError
    cfgm = types.ModuleType("botocore.config")
    cfgm.Config = lambda **k: None
    sys.modules.update({"botocore": types.ModuleType("botocore"), "botocore.exceptions": exc,
                        "botocore.config": cfgm, "boto3": types.SimpleNamespace(client=lambda *a, **k: None)})
from botocore.exceptions import ClientError  # noqa: E402

import governor_core as core  # noqa: E402
import governor_levers as lv  # noqa: E402
import lambda_function as gov  # noqa: E402

FAILS = []
# The suite runs at a pinned clock just after a month start so the v1.3.0 meter's first read (from the 1st) sees
# 30 minutes of the synthetic fleet, not three weeks of it: the fuse tests need their runaways under the $50 cap.
PINNED = datetime(2026, 10, 1, 0, 30, tzinfo=timezone.utc)
gov.now_utc = lambda: PINNED


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


def cerr(code):
    return ClientError({"Error": {"Code": code, "Message": code}}, "op")


# ------------------------------------------------------------------ fakes --
class Pager:
    def __init__(self, fn):
        self.fn = fn

    def paginate(self, **kw):
        yield self.fn(**kw)


class FakeLambda:
    def __init__(self, fns):
        self.fns = {n: dict(v) for n, v in fns.items()}
        self.puts, self.deletes = [], []

    def get_paginator(self, name):
        if name == "list_functions":
            return Pager(lambda **k: {"Functions": [{"FunctionName": n, "MemorySize": v.get("mem", 512),
                                                     "Architectures": ["x86_64"]} for n, v in self.fns.items()]})
        if name == "list_event_source_mappings":
            return Pager(lambda **k: {"EventSourceMappings": []})
        raise AssertionError(name)

    def get_function_concurrency(self, FunctionName):
        if FunctionName not in self.fns:
            raise cerr("ResourceNotFoundException")
        r = self.fns[FunctionName].get("reserved")
        return {} if r is None else {"ReservedConcurrentExecutions": r}

    def put_function_concurrency(self, FunctionName, ReservedConcurrentExecutions):
        self.puts.append((FunctionName, ReservedConcurrentExecutions))
        self.fns[FunctionName]["reserved"] = ReservedConcurrentExecutions

    def delete_function_concurrency(self, FunctionName):
        self.deletes.append(FunctionName)
        self.fns[FunctionName]["reserved"] = None

    def invoke(self, FunctionName, **kw):
        if self.fns[FunctionName].get("reserved") == 0:
            raise cerr("TooManyRequestsException")
        return {"StatusCode": 200}


class FakeBudgets:
    def __init__(self, limit, actual):
        self.limit, self.actual = limit, actual

    def describe_budget(self, AccountId, BudgetName):
        return {"Budget": {"BudgetLimit": {"Amount": str(self.limit)},
                           "CalculatedSpend": {"ActualSpend": {"Amount": str(self.actual)},
                                               "ForecastedSpend": {"Amount": str(self.actual * 1.5)}}}}


class FakeCE:
    def __init__(self, daily_total=20.0):
        self.calls = 0
        self.daily_total = daily_total
        self.usage = {}   # {day: {usage_type: usd}} extra grouped rows (v1.2.0 egress test)
        self.s3_usd = {}  # {day: usd} of the S3 service (v1.5.0 storage fuse)

    def get_cost_and_usage(self, TimePeriod, Granularity, Metrics, GroupBy=None, **kw):
        self.calls += 1
        start = datetime.fromisoformat(TimePeriod["Start"]).date()
        end = datetime.fromisoformat(TimePeriod["End"]).date()
        res, d = [], start
        while d < end:
            item = {"TimePeriod": {"Start": d.isoformat(), "End": (d + timedelta(days=1)).isoformat()},
                    "Total": {"UnblendedCost": {"Amount": str(self.daily_total)}}, "Groups": []}
            if GroupBy and GroupBy[0].get("Key") == "SERVICE":
                item["Groups"] = [{"Keys": ["Amazon Simple Storage Service"], "Metrics": {"UnblendedCost": {"Amount": str(self.s3_usd.get(d.isoformat(), 1.0))}}},
                                  {"Keys": ["AWS Lambda"], "Metrics": {"UnblendedCost": {"Amount": "4"}}}]
                item["Groups"] += [{"Keys": [k], "Metrics": {"UnblendedCost": {"Amount": str(v)}}}
                                   for k, v in getattr(self, "services", {}).get(d.isoformat(), {}).items()]
            elif GroupBy:
                item["Groups"] = [{"Keys": ["TimedStorage-ByteHrs"], "Metrics": {"UnblendedCost": {"Amount": "1.5"}}},
                                  {"Keys": ["Lambda-GB-Second"], "Metrics": {"UnblendedCost": {"Amount": "9"}}}]
                item["Groups"] += [{"Keys": [k], "Metrics": {"UnblendedCost": {"Amount": str(v)}}}
                                   for k, v in self.usage.get(d.isoformat(), {}).items()]
            res.append(item)
            d += timedelta(days=1)
        return {"ResultsByTime": res}


class FakeCW:
    def __init__(self, alarm_state="OK", durations=None, ended=(), burst=()):
        self.alarm_state = alarm_state
        self.durations = durations or {}
        self.timeline = []       # [(datetime, durations)] rate changes over time (v1.4.0 tests); earlier = self.durations
        self.errors = {}         # {fn: errors per hour}
        self.runs = []           # [(datetime, {fn: runs per hour})] over time; an engine not named here runs 10 times an hour
        self.ended = set(ended)  # burned in the past hour but no invocations in the last minutes
        self.burst = set(burst)  # the whole window's burn landed in its first bucket (a burst that ended)
        self.deleted = set()     # alarms someone removed
        self.metrics = []
        self.asked = []          # how many engines each read asked for (v1.8.0: the hourly meter asks only for those that ran)
        self.unlisted = set()    # engines CloudWatch's recently-active list forgot
        self.logs_gb = {}        # {fn: GB of log in the last hour}
        self.storage = {}        # {day: {"StandardStorage": bytes, ..., "objects": n}} daily S3 metrics (v1.5.0)

    def get_paginator(self, name):
        assert name == "list_metrics", name
        types = sorted({st for d in self.storage.values() for st in d if st != "objects"})
        fns = sorted(({fn for d in [self.durations] + [x for _, x in self.timeline] for fn in d}) - self.unlisted)
        return Pager(lambda **k: {"Metrics": [{"MetricName": "Invocations", "Dimensions": [{"Name": "FunctionName", "Value": fn}]} for fn in fns]
                                  + [{"MetricName": "Invocations", "Dimensions": []}]} if k["Namespace"] == "AWS/Lambda" else {"Metrics": [{"MetricName": "BucketSizeBytes", "Dimensions": [
            {"Name": "BucketName", "Value": k["Dimensions"][0]["Value"]}, {"Name": "StorageType", "Value": st}]} for st in types]})

    def rate_at(self, t):
        d = self.durations
        for when, durations in self.timeline:
            if t >= when:
                d = durations
        return d

    def describe_alarms(self, AlarmNames):
        return {"MetricAlarms": [{"AlarmName": n, "StateValue": self.alarm_state, "ActionsEnabled": True,
                                  "AlarmActions": ["arn:aws:sns:us-east-1:1:justhodl-spend-governor"]}
                                 for n in AlarmNames if n not in self.deleted]}

    def get_metric_data(self, MetricDataQueries, StartTime, EndTime, **kw):
        out = []
        if MetricDataQueries and MetricDataQueries[0]["MetricStat"]["Metric"]["Namespace"] == "AWS/S3":
            for q in MetricDataQueries:
                m = q["MetricStat"]["Metric"]
                st = m["Dimensions"][1]["Value"]
                key = "objects" if m["MetricName"] == "NumberOfObjects" else st
                ts, vals = [], []
                for day in sorted(self.storage):
                    d = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
                    if StartTime <= d <= EndTime and key in self.storage[day]:
                        ts.append(d)
                        vals.append(float(self.storage[day][key]))
                out.append({"Id": q["Id"], "Timestamps": ts, "Values": vals})
            return {"MetricDataResults": out}
        if MetricDataQueries and MetricDataQueries[0]["MetricStat"]["Metric"]["Namespace"] == "AWS/Logs":
            return {"MetricDataResults": [{"Id": q["Id"], "Timestamps": [StartTime], "Values": [
                self.logs_gb.get(q["MetricStat"]["Metric"]["Dimensions"][0]["Value"].split("/")[-1], 0.0) * 1024 ** 3]} for q in MetricDataQueries]}
        self.asked.append(len(MetricDataQueries))
        if MetricDataQueries and not MetricDataQueries[0]["MetricStat"]["Metric"].get("Dimensions"):       # the whole account
            q = MetricDataQueries[0]
            every = {fn for d in [self.durations] + [x for _, x in self.timeline] for fn in d}
            r = self.get_metric_data([{"Id": "x%d" % i, "MetricStat": dict(q["MetricStat"], Metric=dict(
                q["MetricStat"]["Metric"], Dimensions=[{"Name": "FunctionName", "Value": fn}]))} for i, fn in enumerate(sorted(every))], StartTime, EndTime)
            self.asked.pop()
            return {"MetricDataResults": [{"Id": q["Id"], "Values": [sum(sum(x["Values"]) for x in r["MetricDataResults"])]}]}
        for q in MetricDataQueries:
            m = q["MetricStat"]["Metric"]
            fn = m["Dimensions"][0]["Value"]
            hours = (EndTime - StartTime).total_seconds() / 3600.0
            period = q["MetricStat"].get("Period") or int(hours * 3600)
            n = max(1, int(round(hours * 3600 / period)))
            vals = []
            for k in range(n):
                t = StartTime + timedelta(seconds=period * k)
                per_h = self.rate_at(t).get(fn, 0.0)
                bh = period / 3600.0
                if m["MetricName"] == "Duration":
                    v = per_h * bh
                elif m["MetricName"] == "Errors":
                    v = self.errors.get(fn, 0.0) * bh if per_h else 0.0
                else:
                    v = next((d[fn] for when, d in reversed(self.runs) if t >= when and fn in d), 10.0) * bh if per_h else 0.0
                vals.append(v)
            if m["MetricName"] == "Invocations" and hours < 0.5 and fn in self.ended:
                vals = [0.0] * n
            if fn in self.burst and n > 1:
                vals = [sum(vals)] + [0.0] * (n - 1)
            out.append({"Id": q["Id"], "Values": vals,
                        "Timestamps": [StartTime + timedelta(seconds=period * k) for k in range(n)]})
        return {"MetricDataResults": out}

    def put_metric_data(self, **kw):
        self.metrics.append(kw)


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.versioning = "Enabled"
        self.versioning_puts = []

    def get_bucket_versioning(self, Bucket):
        return {"Status": self.versioning}

    def put_bucket_versioning(self, Bucket, VersioningConfiguration):
        self.versioning = VersioningConfiguration["Status"]
        self.versioning_puts.append((Bucket, self.versioning))

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise cerr("NoSuchKey")
        return {"Body": types.SimpleNamespace(read=lambda: self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body


class FakeSNS:
    def __init__(self):
        self.sent = []

    def publish(self, **kw):
        self.sent.append(kw)


class Empty:
    """Every other service: nothing running."""
    def get_paginator(self, name):
        return Pager(lambda **k: {"Endpoints": [], "Reservations": []})

    def __getattr__(self, name):
        if name.startswith(("list_training", "list_processing", "list_transform", "list_hyper")):
            return lambda **k: {"TrainingJobSummaries": [], "ProcessingJobSummaries": [], "TransformJobSummaries": [],
                                "HyperParameterTuningJobSummaries": []}
        return lambda **k: {"NotebookInstances": [], "Apps": [], "DBInstances": [], "DBClusters": [],
                            "ServiceSummaryList": [], "clusterArns": [], "ScalableTargets": []}


class Context:
    def get_remaining_time_in_millis(self):
        return 600000


class FakeDDB:
    """The trigger ledger (v1.6.0): breach records the governor reads, marks and sweeps."""
    def __init__(self):
        self.items = {}

    def breach(self, bid, doc, status="pending"):
        self.items[bid] = {"pk": {"S": bid}, "kind": {"S": "breach"}, "status": {"S": status}, "doc": {"S": json.dumps(doc)}}

    def get_item(self, TableName, Key):
        it = self.items.get(Key["pk"]["S"])
        return {"Item": it} if it else {}

    def update_item(self, TableName, Key, UpdateExpression, ExpressionAttributeNames=None, ExpressionAttributeValues=None, **kw):
        import re as _re
        for word in _re.findall(r"(#?[A-Za-z_]+)\s*=", UpdateExpression):      # DynamoDB: a bare reserved word is a ValidationException
            if word.lower() in ("status", "result", "name", "value", "at", "key", "size", "count", "date", "time", "type") and not word.startswith("#"):
                raise cerr("ValidationException")
        it = self.items[Key["pk"]["S"]]
        it["status"] = dict(ExpressionAttributeValues[":s"])
        it["result"] = dict(ExpressionAttributeValues[":r"])

    def scan(self, TableName, FilterExpression=None, ExpressionAttributeNames=None, ExpressionAttributeValues=None, ExclusiveStartKey=None):
        want = (ExpressionAttributeValues or {}).get(":p", {}).get("S", "pending")
        return {"Items": [dict(v) for v in self.items.values() if v.get("kind", {}).get("S") == "breach" and v.get("status", {}).get("S") == want]}


def world(fns, limit=500, actual=100.0, alarm="OK", durations=None, daily=20.0, ended=(), burst=()):
    w = {"lambda": FakeLambda(fns), "budgets": FakeBudgets(limit, actual), "ce": FakeCE(daily),
         "cloudwatch": FakeCW(alarm, durations, ended, burst), "s3": FakeS3(), "sns": FakeSNS(), "dynamodb": FakeDDB()}
    w["lambda-probe"] = w["lambda"]
    gov._clients.clear()
    gov.client = lambda name: w.get(name) or w.setdefault(name, Empty())
    return w


def set_control(w, **kw):
    # The suite is pinned to the 1st of the month and FakeBudgets answers THIS month's actual, so the v1.5.3
    # stale-budget guard is off by default; test_month_rollover_with_a_stale_budget_figure_does_not_refreeze turns it on.
    # and "one dear look stays off" (v1.9.0) has a test of its own; the older tests are about the 6 h holds.
    c = {"mode": "enforce", "thresholds": {"budget_rollover_days": 0, "anom_perm_usd": 1e9}}
    c.update(kw)
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "control.json", Body=json.dumps(c).encode())


def state_of(w):
    return json.loads(w["s3"].objects[gov.PREFIX + "state.json"])


FLEET = {"justhodl-spend-governor": {"reserved": 1}, "justhodl-guardrail-notify": {},
         "justhodl-alpha": {"reserved": None}, "justhodl-beta": {"reserved": 1}, "justhodl-gamma": {"reserved": 5},
         "justhodl-quarantined": {"reserved": 0}, "justhodl-spend-governor-canary": {}}


# -------------------------------------------------------------- core tests --
def test_thresholds_mid_month():
    now = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)
    th = core.thresholds(500, 300, now, 20, 5, core.merged_cfg())
    check(abs(th["days_left"] - 14.5) < 0.01, "days_left 14.5 on Nov 16 noon")
    check(abs(th["freeze_at"] - 407.5) < 0.01, "freeze line = 500 - (5*14.5 + 20/2 + 10) = 407.5")
    check(abs(th["brake_at"] - 387.5) < 0.01 and th["steps"] == [387.5, 394.17, 400.83], "one normal day below it, in three steps")
    late = core.thresholds(500, 300, datetime(2026, 11, 30, 18, 0, tzinfo=timezone.utc), 20, 5, core.merged_cfg())
    check(abs(late["freeze_at"] - late["brake_at"] - 5) < 0.01, "in the last hours the steps sit closer: nothing is paused for money the month cannot cost any more")
    check(not th["cap_at_risk_even_frozen"], "freezing now keeps the month under the cap")


def test_thresholds_floor_and_risk():
    now = datetime(2026, 11, 2, 0, 0, tzinfo=timezone.utc)
    th = core.thresholds(500, 50, now, 20, 30, core.merged_cfg())
    check(th["freeze_at"] == 250 and th["freeze_line_floored"], "freeze line floored at 50% of cap")
    check(th["cap_at_risk_even_frozen"], "residual alone overruns the cap -> flagged")


def test_decide():
    cfg = core.merged_cfg()
    th = {"cap": 500, "freeze_at": 400, "brake_at": 360}
    check(core.decide("NORMAL", 365, th, None, cfg)[0] == "BRAKE", "NORMAL -> BRAKE at the brake line")
    check(core.decide("NORMAL", 401, th, None, cfg)[0] == "FREEZE", "NORMAL -> FREEZE straight past both lines")
    check(core.decide("FREEZE", 300, th, 500, cfg)[0] == "FREEZE", "lines drifting up never release a freeze")
    th2 = {"cap": 800, "freeze_at": 700, "brake_at": 650}
    check(core.decide("FREEZE", 450, th2, 500, cfg)[0] == "NORMAL", "cap raise releases when MTD clears the lines")
    check(core.decide("FREEZE", 695, th2, 500, cfg)[0] == "FREEZE", "cap raise inside hysteresis holds")
    check(core.decide("FREEZE", 450, th, 500, cfg, suppressed=True)[0] == "NORMAL", "operator suppression wins")


def test_pause_order_and_runaway():
    cfg = core.merged_cfg()
    order = gov.pause_order()
    group = lambda n: core.pause_group("justhodl-" + n, order)
    for n in ("symdir", "chart-data", "polygon-eod", "asset-picker", "pick-models", "best-setups", "katlin", "investor-styles", "daily-report-v3", "morning-intelligence", "econ-calendar", "smart-money-footprints",
              "bank-factors", "fmp-walker", "search-library", "buy-check", "sell-rules", "regime-board", "equity-research"):
        check(group(n) == 3, "%s is paused last" % n)
    for n in ("bank-histories", "imf-full", "transcript-indexer", "research-backtest", "sec-bulk", "eia-bank", "fred-tag-crawler", "engine-registry"):
        check(group(n) == 1, "%s is background work, paused first" % n)
    check(group("labor-leading") == 2 and core.pause_group("something-else", order) == 2, "an engine nobody listed is in the middle")
    fleet = ["justhodl-symdir", "justhodl-imf-full", "justhodl-labor-leading", "justhodl-dr-snapshot"]
    check(core.pause_targets(fleet, {"justhodl-dr-snapshot"}, order, 1, ("x",)) == ["justhodl-imf-full", "x"], "step 1: background and the always-list, never an exempt one")
    check(core.pause_targets(fleet, set(), order, 3)[-1] == "justhodl-symdir", "step 3 ends with the charts")
    names = [p.name for p in HERE.parents[1].iterdir() if p.is_dir()]
    n = [sum(1 for x in names if core.pause_group(x, order) == g) for g in (1, 2, 3)]
    check(min(n) > 60, "every step pauses a real part of the fleet (%s)" % n)
    unused = [p for k in ("first", "last") for p in order[k] if not __import__("fnmatch").filter([x[9:] if x.startswith("justhodl-") else x for x in names], p)]
    check(len(unused) <= 6, "the list names engines that exist (%s)" % unused)
    run = core.runaway_functions({"loop": 300, "coord": 80, "ok": 1}, 20, {"coord"}, cfg)
    check(run == ["loop"], "fuse picks the runaway, never an exempt function")
    check(core.runaway_functions({"a": 25, "b": 1}, 20, set(), cfg) == [], "no fuse while the fleet is near normal")


def test_baseline_and_residual():
    today = datetime(2026, 10, 17).date()
    daily = {(today - timedelta(days=i)).isoformat(): (550.0 if i <= 4 else 20.0) for i in range(1, 20)}
    b, src = core.baseline_from_daily(daily, today, core.merged_cfg())
    check(b == 20.0 and src == "median14", "a 4-day spike cannot drag the baseline (median of 14)")
    usage = {(today - timedelta(days=i)).isoformat(): {"TimedStorage-ByteHrs": 80.0 if i <= 3 else 0.8,
                                                       "Lambda-GB-Second": 400.0} for i in range(1, 8)}
    r, _ = core.residual_from_usage(usage, today, core.merged_cfg())
    check(abs(r - 0.8) < 1e-9, "residual = min of persistent lines over 7 days, compute lines excluded")
    check(core.effective_cap(500, {"cap_overrides": {"2026-10": {"cap_usd": 3300}}},
                             datetime(2026, 10, 20, tzinfo=timezone.utc)) == (3300.0, "override:2026-10"), "month override")
    check(core.effective_cap(500, {"cap_overrides": {"2026-10": {"cap_usd": 3300}}},
                             datetime(2026, 11, 1, tzinfo=timezone.utc)) == (500.0, "budget"), "override ends with its month")
    check(abs(core.lambda_cost_per_day(3600000, 0, 1024, "x86_64", 1) - 1.440001) < 1e-3, "GB-s pricing math")


# ----------------------------------------------------------- handler flows --
def test_monitor_mode_never_mutates():
    w = world(FLEET, actual=480)
    set_control(w, mode="monitor")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["decision"] == "FREEZE" and out["stage"] == "NORMAL", "monitor mode decides FREEZE but stays NORMAL")
    check(not w["lambda"].puts, "monitor mode makes no Lambda changes")
    check(any("[monitor]" in m["Subject"] for m in w["sns"].sent), "monitor notice is tagged")
    n = len(w["sns"].sent)
    gov.lambda_handler({"action": "tick"}, Context())
    check(len(w["sns"].sent) == n, "monitor escalation notice is sent once a day, not every tick")


def test_freeze_and_exact_restore():
    w = world(FLEET, actual=480)
    set_control(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    fz = w["lambda"].fns
    check(out["stage"] == "FREEZE" and st["stage"] == "FREEZE", "enforce mode freezes past the freeze line")
    check(fz["justhodl-alpha"]["reserved"] == 0 and fz["justhodl-beta"]["reserved"] == 0 and fz["justhodl-gamma"]["reserved"] == 0,
          "every non-exempt function throttled to 0")
    check(fz["justhodl-spend-governor"]["reserved"] == 1 and fz["justhodl-guardrail-notify"].get("reserved") is None,
          "governor and exempt functions untouched")
    check("lambda:justhodl-quarantined" not in st["ledger"], "an already-throttled function is not claimed by the ledger")
    check(st["ledger"]["lambda:justhodl-gamma"]["before"] == {"reserved": 5}, "ledger keeps the BEFORE value")
    check(any("FREEZE" in m["Subject"] for m in w["sns"].sent), "freeze notification sent")
    fz["justhodl-beta"]["reserved"] = 7  # a human changed this one during the freeze
    res = gov.lambda_handler({"action": "restore", "suppress_hours": 24}, Context())
    check(fz["justhodl-alpha"]["reserved"] is None, "unset concurrency restored by delete")
    check(fz["justhodl-gamma"]["reserved"] == 5, "explicit concurrency restored to its old value")
    check(fz["justhodl-beta"]["reserved"] == 7, "a change made during the freeze wins over the restore")
    check(fz["justhodl-quarantined"]["reserved"] == 0, "the pre-existing quarantine is left alone")
    check(res["restored"].get("restored") == 3 and res["restored"].get("skipped_changed") == 1, "restore counts")
    out2 = gov.lambda_handler({"action": "tick"}, Context())
    check(out2["stage"] == "NORMAL" and "suppressed" in out2["reason"], "suppression holds after an operator release")


def test_month_rollover_restores_cap_but_not_fuse():
    w = world(FLEET, actual=480)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    st["month"] = "2026-01"
    st["ledger"]["lambda:justhodl-alpha"]["stage"] = "FUSE"
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "state.json", Body=json.dumps(st).encode())
    w["budgets"].actual = 5.0
    out = gov.lambda_handler({"action": "tick"}, Context())
    fz = w["lambda"].fns
    check(out["rollover"].get("restored", 0) >= 2 and out["stage"] == "NORMAL", "new month lifts the freeze")
    check(fz["justhodl-gamma"]["reserved"] == 5, "frozen function restored on the 1st")
    check(fz["justhodl-alpha"]["reserved"] == 0, "runaway-fuse hold survives the month boundary")


def test_budget_actual_that_is_last_months_is_recognised():
    cfg = core.merged_cfg()
    first = datetime(2026, 11, 1, 0, 7, tzinfo=timezone.utc)
    check(core.budget_actual_is_last_months(1176.94, 0.0, first, 10.26, cfg), "Nov 1 00:07: October's $1,176.94 vs CE $0.00 -> last month's")
    check(core.budget_actual_is_last_months(1176.94, None, first, 10.26, cfg), "same with Cost Explorer unavailable")
    check(not core.budget_actual_is_last_months(12.0, 9.5, first, 10.26, cfg), "a plausible first-day actual is kept")
    check(not core.budget_actual_is_last_months(None, 0.0, first, 10.26, cfg), "no budget actual: nothing to ignore")
    check(not core.budget_actual_is_last_months(1176.94, 0.0, datetime(2026, 11, 3, 0, 7, tzinfo=timezone.utc), 10.26, cfg),
          "after budget_rollover_days the budget is trusted again")
    check(core.budget_actual_is_last_months(40.0, 0.0, first, 0.0, cfg) and not core.budget_actual_is_last_months(14.0, 0.0, first, 0.0, cfg),
          "a zero baseline still leaves $15 of room (3 days x the $5 floor)")


def test_month_rollover_with_a_stale_budget_figure_does_not_refreeze():
    """2026-11-01 00:07 UTC (issue #131): the rollover restored the October freeze and the same tick re-froze 904 functions
    because describe_budget still answered October's total.  With v1.5.3 the stale figure is ignored."""
    w = world(FLEET, actual=480)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(st["stage"] == "FREEZE", "last month ended frozen")
    st["month"] = "2026-09"
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "state.json", Body=json.dumps(st).encode())
    set_control(w, thresholds={"budget_rollover_days": 2})   # the live default
    # the budget still says 480 (last month's total); Cost Explorer sees one day of the synthetic $20/day fleet
    out = gov.lambda_handler({"action": "tick"}, Context())
    fz = w["lambda"].fns
    check(out["rollover"].get("restored", 0) >= 2, "new month lifts the freeze")
    check(out["stage"] == "NORMAL" and out["decision"] == "NORMAL", "the stale $480 does not re-freeze the fleet: stage %s" % out["stage"])
    check(out["thresholds"]["sources"].get("budget_actual_ignored") and out["thresholds"]["mtd"] < 100,
          "the ignored figure is declared in sources; MTD comes from Cost Explorer")
    check(fz["justhodl-gamma"]["reserved"] == 5 and fz["justhodl-alpha"]["reserved"] is None, "functions stay restored")
    check(not any("-escalate-freeze.json" in k and "2026-10-01" in k for k in w["s3"].objects), "no escalate-freeze record")
    st2 = gov.lambda_handler({"action": "status"}, Context())
    check(st2["thresholds"]["sources"].get("budget_actual_ignored") and st2["thresholds"]["mtd"] < 100, "status reports the same MTD and sources")
    # day 3 of the month: a budget at 480 is trusted again and freezes
    gov.now_utc = lambda: PINNED + timedelta(days=2, hours=1)
    try:
        out = gov.lambda_handler({"action": "tick"}, Context())
        check(out["stage"] == "FREEZE", "after budget_rollover_days the budget figure counts again")
    finally:
        gov.now_utc = lambda: PINNED


def age_fuse(w, hours=1.0):
    """Pretend the previous fuse check (and every suspect) happened `hours` ago."""
    st = state_of(w)
    then = (gov.now_utc() - timedelta(hours=hours)).isoformat()
    st["fuse"]["checked_at"] = then
    st["fuse"]["suspects"] = {k: then for k in (st["fuse"].get("suspects") or {})}
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "state.json", Body=json.dumps(st).encode())


def test_runaway_fuse_two_strikes():
    durations = {"justhodl-alpha": 900000000.0, "justhodl-gamma": 10000.0}  # ms per hour
    w = world(FLEET, actual=50, alarm="ALARM", durations=durations)
    set_control(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["fuse"].get("new") == [] and out["fuse"].get("suspects") == ["justhodl-alpha"],
          "strike one only marks the runaway as a suspect")
    check(w["lambda"].fns["justhodl-alpha"].get("reserved") is None, "nothing throttled on strike one")
    age_fuse(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(out["fuse"].get("new") == ["justhodl-alpha"], "strike two (0.8-3 h later) throttles the runaway")
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and st["ledger"]["lambda:justhodl-alpha"]["stage"] == "FUSE",
          "fuse entry recorded with stage FUSE")
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5 and out["stage"] == "NORMAL", "nothing else touched")
    gov.lambda_handler({"action": "restore"}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "plain restore keeps fuse holds")
    r = gov.lambda_handler({"action": "restore", "include_fuse": True, "only_ids": ["justhodl-alpha"]}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] is None and r["stage"] == "NORMAL", "include_fuse + only_ids releases it")


def test_fuse_ignores_a_storm_that_already_ended():
    """ops 6523 regression: a 2 h window still held the pre-quarantine storm and re-throttled fixed engines."""
    durations = {"justhodl-alpha": 900000000.0}
    w = world(FLEET, actual=50, alarm="ALARM", durations=durations, ended=("justhodl-alpha",))
    set_control(w)
    gov.lambda_handler({"action": "fuse_check"}, Context())
    age_fuse(w)
    out = gov.lambda_handler({"action": "fuse_check"}, Context())
    check(out.get("new") == [] and not out.get("suspects"), "no suspect, no throttle once invocations stopped")
    check(w["lambda"].fns["justhodl-alpha"].get("reserved") is None, "fixed engine left running")


def test_partial_restore_keeps_the_freeze():
    w = world(FLEET, actual=480)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    r = gov.lambda_handler({"action": "restore", "only_ids": ["justhodl-gamma"]}, Context())
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5 and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0,
          "only the named function is released")
    check(r["stage"] == "FREEZE", "a partial release does not pretend the freeze is over")


def test_drift_during_freeze_rethrottles_and_keeps_the_new_value():
    w = world(FLEET, actual=480)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    w["lambda"].fns["justhodl-gamma"]["reserved"] = 2  # an ops script changed it mid-freeze
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 0, "drift is re-throttled on the next tick")
    check(st["ledger"]["lambda:justhodl-gamma"]["before"] == {"reserved": 2}, "the mid-freeze value is what gets restored")
    check(out["fuse"].get("reason", "").startswith("frozen"), "no fuse metric reads while frozen")
    gov.lambda_handler({"action": "restore"}, Context())
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 2, "restore puts back the value set during the freeze")


def test_cap_raise_releases():
    w = world(FLEET, actual=480)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    w["budgets"].limit = 900
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["stage"] == "NORMAL" and w["lambda"].fns["justhodl-gamma"]["reserved"] == 5,
          "raising the AWS Budget amount releases the freeze on the next tick")


def test_october_override_cap():
    w = world(FLEET, actual=2400)
    set_control(w, cap_overrides={gov.core.month_key(gov.now_utc()): {"cap_usd": 99999}})
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["stage"] == "NORMAL" and out["thresholds"]["cap_source"].startswith("override"),
          "a per-month override cap is honoured")


def test_sns_trigger_and_selftest():
    w = world(FLEET, actual=10)
    set_control(w)
    out = gov.lambda_handler({"Records": [{"EventSource": "aws:sns", "Sns": {"Message": "AWS Budgets"}}]}, Context())
    check(out["trigger"] == "budget-sns", "Budgets SNS message runs a tick")
    st = gov.lambda_handler({"action": "selftest"}, Context())
    check(st["ok"] is True and w["lambda"].fns["justhodl-spend-governor-canary"].get("reserved") is None,
          "canary selftest round trip leaves the canary as it was")
    bad = gov.lambda_handler({"action": "selftest", "function": "justhodl-alpha"}, Context())
    check("error" in bad and w["lambda"].fns["justhodl-alpha"].get("reserved") is None, "selftest refuses real engines")


class FakeAAS:
    def __init__(self, refuse=None):
        self.registered, self.refuse = [], refuse

    def register_scalable_target(self, **kw):
        if self.refuse:
            raise ClientError({"Error": {"Code": "ValidationException", "Message": self.refuse}}, "RegisterScalableTarget")
        self.registered.append(kw)


class FakeSM:
    def __init__(self, running, status="InService", refuse=None):
        self.running, self.status, self.refuse, self.updates = running, status, refuse, []

    def describe_endpoint(self, EndpointName):
        return {"EndpointStatus": self.status, "ProductionVariants": [
            {"VariantName": "owned", "CurrentInstanceCount": self.running, "DesiredInstanceCount": self.running}]}

    def update_endpoint_weights_and_capacities(self, **kw):
        if self.refuse:
            raise ClientError({"Error": {"Code": "ValidationException", "Message": self.refuse}}, "UpdateEndpoint")
        self.updates.append(kw)


def smasync_entry(desired=1):
    return lv.entry("smasync", "endpoint/ep/variant/owned", "FREEZE",
                    {"endpoint": "ep", "variant": "owned", "min": 0, "max": 1, "suspended": lv.NO_SUSPEND,
                     "desired": desired})


def test_smasync_lever():
    def ctx_of(aas, sm):
        return types.SimpleNamespace(c=lambda name: {"application-autoscaling": aas, "sagemaker": sm}[name])
    aas, sm = FakeAAS(), FakeSM(running=0)
    e = smasync_entry(desired=1)  # snapshot said 1, the endpoint has since drained to 0
    lv.smasync_apply(ctx_of(aas, sm), e)
    check(aas.registered and aas.registered[0]["SuspendedState"]["DynamicScalingOutSuspended"] is True
          and aas.registered[0]["SuspendedState"]["DynamicScalingInSuspended"] is False,
          "smasync suspends scale-out and leaves scale-in live")
    check(not sm.updates, "no capacity update for an endpoint already at 0 (decided on current state, not snapshot)")
    aas, sm = FakeAAS(), FakeSM(running=1, refuse="Cannot update in-progress endpoint")
    e = smasync_entry()
    lv.smasync_apply(ctx_of(aas, sm), e)
    check(aas.registered and "in-progress" in e.get("scale_down_note", ""),
          "a refused scale-down is a note, the suspension still counts (%s)" % e.get("scale_down_note"))
    aas, sm = FakeAAS(), FakeSM(running=2)
    e = smasync_entry()
    lv.smasync_apply(ctx_of(aas, sm), e)
    check(sm.updates and sm.updates[0]["DesiredWeightsAndCapacities"][0]["DesiredInstanceCount"] == 0
          and e.get("scaled_down_from") == 2, "a running InService variant is dropped to 0 now")
    aas, sm = FakeAAS(), FakeSM(running=1, status="Updating")
    e = smasync_entry()
    lv.smasync_apply(ctx_of(aas, sm), e)
    check(not sm.updates and "Updating" in e.get("scale_down_note", ""), "no capacity update while Updating")
    # full apply path: a refused registration is recorded with the service's own message
    ctx = types.SimpleNamespace(c=lambda name: {"application-autoscaling": FakeAAS(refuse="why it failed"),
                                                "sagemaker": FakeSM(0)}[name],
                                time_left=lambda: 600, ledger={})
    e = smasync_entry()
    gov.apply_entries(ctx, [e], True, datetime(2026, 10, 17, tzinfo=timezone.utc))
    check(e["status"] == "failed" and e["error"] == "ValidationException" and e["error_msg"] == "why it failed",
          "failed apply keeps the error message in the ledger (%s)" % e.get("error_msg"))
    ctx.c = lambda name: {"application-autoscaling": FakeAAS(), "sagemaker": FakeSM(0)}[name]
    gov.apply_entries(ctx, [e], True, datetime(2026, 10, 17, 1, tzinfo=timezone.utc))
    check(e["status"] == "applied" and "error" not in e and "error_msg" not in e,
          "a later success clears the old error")


def alarm_record(name="justhodl-runaway-concurrency", state="ALARM"):
    msg = {"AlarmName": name, "NewStateValue": state, "NewStateReason": "Threshold Crossed: 3 datapoints"}
    return {"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps(msg)}}]}


def test_fast_fuse_selection():
    cfg = core.merged_cfg()
    costs = {"loop": 400.0, "other": 30.0, "small": 1.0}
    b = {"loop": [390.0, 410.0, 400.0], "other": [90.0, 0.0, 0.0]}
    check(core.fast_fuse_targets(costs, b, set(), cfg) == ["loop"],
          "fast fuse picks the sustained burner, not a 5% sharer whose burn already stopped")
    check(core.fast_fuse_targets(costs, b, {"loop"}, cfg) == [], "an exempt function is never fast-fused")
    check(core.fast_fuse_targets({"burst": 300.0}, {"burst": [900.0, 0.0, 0.0]}, set(), cfg) == [],
          "a burst that ended inside the window (the 2026-10-10 654-copy fan-out) is ignored")
    check(core.fast_fuse_targets({"a": 15.0}, {"a": [15.0, 15.0, 15.0]}, set(), cfg) == [],
          "below the $20/day floor nothing is fused")
    many = {"f%d" % i: 100.0 for i in range(9)}
    check(len(core.fast_fuse_targets(many, {k: [100.0] * 3 for k in many}, set(), cfg)) == 5,
          "at most 5 functions per alarm")


def test_alarm_runs_the_fast_fuse():
    durations = {"justhodl-alpha": 900000000.0, "justhodl-gamma": 10000.0}  # ms per hour: ~$180/day vs pennies
    w = world(FLEET, actual=50, durations=durations)
    set_control(w)
    out = gov.lambda_handler(alarm_record(), Context())
    st = state_of(w)
    check(out.get("new") == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0,
          "a sustained-runaway alarm throttles the runaway in the same invocation (%s)" % out.get("new"))
    check(st["ledger"]["lambda:justhodl-alpha"]["stage"] == "FUSE", "fast-fuse hold is a FUSE entry (survives the 1st)")
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "fast fuse leaves every other function alone")
    check(any("STOPPED" in m["Subject"] for m in w["sns"].sent), "fast fuse sends a notification")
    again = gov.lambda_handler(alarm_record("justhodl-runaway-duration"), Context())
    check(again.get("checked") is False, "a second alarm within 5 minutes does not re-run the fast fuse")
    ok = gov.lambda_handler(alarm_record(state="OK"), Context())
    check(ok.get("action") == "none", "an OK transition does nothing")
    guard = gov.lambda_handler(alarm_record("justhodl-guard-lambda-concurrency"), Context())
    check(guard.get("action") == "none", "short-window guard alarms never trigger the fast fuse")
    r = gov.lambda_handler({"action": "restore", "include_fuse": True, "only_ids": ["justhodl-alpha"]}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] is None, "operator restore releases a fast-fuse hold")


def test_fast_fuse_ignores_a_burst_that_ended():
    w = world(FLEET, actual=50, durations={"justhodl-alpha": 900000000.0}, burst=("justhodl-alpha",))
    set_control(w)
    out = gov.lambda_handler(alarm_record(), Context())
    check(out.get("new") == [] and w["lambda"].fns["justhodl-alpha"].get("reserved") is None,
          "a function whose burn stopped inside the alarm window is not throttled")


def test_fast_fuse_monitor_mode_changes_nothing():
    w = world(FLEET, actual=50, durations={"justhodl-alpha": 900000000.0})
    set_control(w, mode="monitor")
    gov.lambda_handler(alarm_record(), Context())
    check(w["lambda"].fns["justhodl-alpha"].get("reserved") is None, "monitor mode reports, never throttles")


def test_budgets_sns_still_ticks():
    w = world(FLEET, actual=10)
    set_control(w)
    out = gov.lambda_handler({"Records": [{"EventSource": "aws:sns", "Sns": {"Message": "AWS Budget Notification"}}]},
                             Context())
    check(out.get("trigger") == "budget-sns", "a plain-text Budgets notice still runs a tick")


def test_guardrails_watch_themselves():
    w = world(FLEET, actual=10)
    set_control(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out.get("guardrails", {}).get("problems") == [], "all runaway alarms present -> no problem reported")
    w["cloudwatch"].deleted.add("justhodl-runaway-concurrency")
    n = len(w["sns"].sent)
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["guardrails"]["problems"] == ["justhodl-runaway-concurrency is missing"], "a deleted alarm is reported")
    check(any("guardrails degraded" in m["Subject"] for m in w["sns"].sent[n:]), "and e-mailed")
    m = len(w["sns"].sent)
    gov.lambda_handler({"action": "tick"}, Context())
    check(not any("guardrails degraded" in x["Subject"] for x in w["sns"].sent[m:]), "at most once a day")


def test_plan_is_read_only():
    w = world(FLEET, actual=10)
    set_control(w)
    p = gov.lambda_handler({"action": "plan", "stage": "FREEZE"}, Context())
    check(p["would_act_on"].get("lambda") == 4 and not w["lambda"].puts, "plan lists 4 Lambdas and changes nothing")
    check("justhodl-guardrail-notify" in p["exempt"], "plan reports the exempt set")


# ------------------------------------------------------------- v1.2.0 tests --
class FakeEvents:
    def __init__(self, rules):
        self.rules = {r["Name"]: dict(r) for r in rules}
        self.puts = []

    def list_event_buses(self, **kw):
        return {"EventBuses": [{"Name": "default"}]}

    def get_paginator(self, op):
        assert op == "list_rules", op
        return Pager(lambda **k: {"Rules": [dict(r) for r in self.rules.values()]})

    def describe_rule(self, Name, EventBusName="default"):
        return dict(self.rules[Name])

    def put_rule(self, **kw):
        self.puts.append(kw["Name"])
        self.rules[kw["Name"]] = dict(kw)
        return {}


class FakeScheduler:
    def __init__(self, scheds):
        self.items = {s["Name"]: dict(s, FlexibleTimeWindow={"Mode": "OFF"},
                                      Target={"Arn": "arn:aws:lambda:us-east-1:1:function:" + s.pop("fn"),
                                              "RoleArn": "r", "Input": "{\"token\":\"SYNTHETIC\"}"}) for s in scheds}
        self.updates = []

    def get_paginator(self, op):
        if op == "list_schedule_groups":
            return Pager(lambda **k: {"ScheduleGroups": [{"Name": "default"}]})
        return Pager(lambda **k: {"Schedules": [{"Name": n, "GroupName": "default", "State": v["State"]}
                                               for n, v in self.items.items()]})

    def get_schedule(self, Name, GroupName="default"):
        return dict(self.items[Name], GroupName=GroupName)

    def update_schedule(self, **kw):
        self.updates.append(kw["Name"])
        assert kw["Target"].get("Input") == "{\"token\":\"SYNTHETIC\"}", "payload must be passed back whole"
        self.items[kw["Name"]] = dict(kw)
        return {}


def cadence_world(**kw):
    w = world(FLEET, actual=10, **kw)
    w["events"] = FakeEvents([
        {"Name": "fast-5min", "ScheduleExpression": "rate(5 minutes)", "State": "ENABLED", "Description": "d"},
        {"Name": "off-fast", "ScheduleExpression": "rate(1 minute)", "State": "DISABLED"},
        {"Name": "daily", "ScheduleExpression": "cron(0 12 * * ? *)", "State": "ENABLED"},
        {"Name": "managed", "ScheduleExpression": "rate(1 minute)", "State": "ENABLED", "ManagedBy": "aws"}])
    w["scheduler"] = FakeScheduler([
        {"Name": "justhodl-spend-governor-tick", "ScheduleExpression": "cron(7 * * * ? *)", "State": "ENABLED", "fn": "justhodl-spend-governor"},
        {"Name": "hourly-sched", "ScheduleExpression": "cron(20 * * * ? *)", "State": "ENABLED", "fn": "justhodl-alpha"},
        {"Name": "allowed-fast", "ScheduleExpression": "rate(10 minutes)", "State": "ENABLED", "fn": "justhodl-beta"}])
    return w


def test_cadence_sentinel_retimes_fast_triggers_once_a_day_and_restores_on_request():
    w = cadence_world()
    set_control(w, cadence_exempt=["sched:allowed-fast"])
    out = gov.lambda_handler({"action": "tick"}, Context())
    c = out["cadence"]
    check(c["violators"] == 2 and c["fixed"] == 2 and not c["errors"], "sentinel: 2 violators (5-min rule, hourly schedule), both retimed")
    check(w["events"].puts == ["fast-5min"] and w["scheduler"].updates == ["hourly-sched"], "exactly those two were written")
    check(not core_violates(w["events"].rules["fast-5min"]["ScheduleExpression"]) and
          w["events"].rules["fast-5min"]["State"] == "ENABLED" and w["events"].rules["fast-5min"]["Description"] == "d",
          "rule retimed to a daily expression, still enabled, description kept")
    check(w["events"].rules["off-fast"]["ScheduleExpression"] == "rate(1 minute)", "a disabled rule is not a running engine: untouched")
    check(w["scheduler"].items["justhodl-spend-governor-tick"]["ScheduleExpression"] == "cron(7 * * * ? *)", "own tick exempt")
    check(w["scheduler"].items["allowed-fast"]["ScheduleExpression"] == "rate(10 minutes)", "control.json cadence_exempt honoured")
    check(any("cadence" in m["Subject"] for m in w["sns"].sent), "operator told")
    out2 = gov.lambda_handler({"action": "tick"}, Context())
    check("cadence" not in out2, "runs once a day")
    st = gov.lambda_handler({"action": "status"}, Context())
    check(st["cadence_fixed"] == 2 and st["cadence"]["violators"][0]["name"] in ("fast-5min", "hourly-sched"), "status shows it")
    r = gov.lambda_handler({"action": "cadence_restore", "names": ["hourly-sched"]}, Context())
    check(w["scheduler"].items["hourly-sched"]["ScheduleExpression"] == "cron(20 * * * ? *)" and r["remaining"] == 1,
          "cadence_restore puts the recorded expression back, the other fix stays recorded")


def test_cadence_sentinel_monitor_mode_reports_only():
    w = cadence_world()
    set_control(w, mode="monitor")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["cadence"]["violators"] == 3 and out["cadence"]["fixed"] == 0 and not w["events"].puts and not w["scheduler"].updates,
          "monitor mode: 3 reported (allowed-fast not exempt here), nothing written")
    set_control(w, cadence_enforce=False)
    w["s3"].objects.pop(gov.PREFIX + "state.json")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["cadence"]["fixed"] == 0 and not w["events"].puts, "cadence_enforce=false: enforce mode still only reports")


def core_violates(expr):
    import cadence_core
    return cadence_core.violates(expr)


def test_diffuse_storm_fuse():
    cfg = core.merged_cfg()
    exempt = {"justhodl-spend-governor"}
    calm = {"f%d" % i: 0.3 for i in range(30)}
    check(core.diffuse_targets(calm, 4.0, exempt, cfg) == [], "normal fleet: nothing")
    storm = {"f%d" % i: 4.0 for i in range(30)}          # $120/day spread over 30 functions, none >= $20
    storm["justhodl-spend-governor"] = 50.0
    picks = core.diffuse_targets(storm, 4.0, exempt, cfg)
    check(core.runaway_functions({k: v for k, v in storm.items() if k != "justhodl-spend-governor"}, 4.0, exempt, cfg) == [],
          "the single-function fuse is blind to it")
    check(len(picks) == 26 and "justhodl-spend-governor" not in picks, "diffuse fuse picks the hottest covering 60%% of the burn (%d)" % len(picks))
    picks = core.diffuse_targets({"a": 100.0, "b": 1.0}, 4.0, exempt, cfg)
    check(picks == ["a"], "a function under diffuse_min_fn_usd_day is never picked")
    check(core.diffuse_targets(storm, 60.0, exempt, cfg) == [], "a fleet that is normally this busy is not a storm")


def test_hourly_fuse_trips_on_a_diffuse_storm():
    fns = dict(FLEET)
    fns.update({"justhodl-d%d" % i: {"reserved": None} for i in range(12)})
    durations = {"justhodl-d%d" % i: 40000000.0 for i in range(12)}     # each ~$8/day at 512 MB: no single runaway, fleet ~$96/day
    w = world(fns, actual=50, alarm="ALARM", durations=durations)
    set_control(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["fuse"].get("new") == [] and len(out["fuse"].get("suspects") or []) >= 8, "strike one: the storm's functions become suspects")
    age_fuse(w)
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(len(out["fuse"].get("new") or []) >= 8 and all(n.startswith("justhodl-d") for n in out["fuse"]["new"]),
          "strike two: the diffuse storm is throttled (%d functions)" % len(out["fuse"].get("new") or []))
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "a quiet function is untouched")
    check(any("diffuse" in m["Message"] for m in w["sns"].sent), "the alert says it was a diffuse trip")


def test_fast_fuse_trips_on_a_sustained_diffuse_storm():
    fns = dict(FLEET)
    fns.update({"justhodl-d%d" % i: {"reserved": None} for i in range(12)})
    durations = {"justhodl-d%d" % i: 40000000.0 for i in range(12)}
    w = world(fns, actual=50, alarm="ALARM", durations=durations)
    set_control(w)
    out = gov.lambda_handler(alarm_record(), Context())
    check(out.get("diffuse") is None and len(out.get("new") or []) >= 8, "alarm + no dominant function -> diffuse picks throttled")
    w2 = world(fns, actual=50, alarm="ALARM", durations=durations, burst=["justhodl-d%d" % i for i in range(12)])
    set_control(w2)
    out = gov.lambda_handler(alarm_record(), Context())
    check(out.get("new") == [], "a diffuse burst that already ended is not throttled")


def test_egress_alert_once_a_day():
    w = world(FLEET, actual=10)
    set_control(w)
    yday = (gov.now_utc() - timedelta(days=1)).date().isoformat()
    w["ce"].usage = {yday: {"USE1-DataTransfer-Out-Bytes": 9.5, "TimedStorage-ByteHrs": 2.0}}
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["egress"]["alert"] and out["egress"]["usd"] == 9.5, "yesterday's data-transfer-out above the line is flagged")
    n = sum(1 for m in w["sns"].sent if "egress" in m["Subject"])
    gov.lambda_handler({"action": "tick"}, Context())
    check(n == 1 and sum(1 for m in w["sns"].sent if "egress" in m["Subject"]) == 1, "one alert a day")
    check(core.egress_usd_by_day({"d": {"TimedStorage": 1.0}}) == {}, "storage is not egress")


# ------------------------------------------------------------- v1.3.0 tests --
def at(iso):
    """Pin the governor's clock."""
    t = datetime.fromisoformat(iso).replace(tzinfo=timezone.utc)
    gov.now_utc = lambda: t
    return t


def test_meter_accumulates_month_to_date_lambda_cost_and_reconciles_daily():
    durations = {"justhodl-alpha": 20000000.0, "justhodl-gamma": 1000.0}        # ms per hour at 512 MB
    w = world(FLEET, actual=10, durations=durations)
    set_control(w)
    at("2026-10-20T12:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    m = st["meter"]
    check(out["meter"]["ran"] and out["meter"]["reconciled"] and m["reads"] == 1, "first read of the month reconciles from the 1st")
    expected = core.lambda_cost_usd(20000000.0 * m["last_window_h"], 10.0 * m["last_window_h"], 512, "x86_64")
    check(abs(m["mtd"]["justhodl-alpha"] - expected) < 0.05 * expected, "month-to-date equals duration x memory x price + requests (%.2f vs %.2f)" % (m["mtd"]["justhodl-alpha"], expected))
    check(m["mtd"].get("justhodl-beta") is None, "a function that never ran has no row (Duration is only read for active functions)")
    at("2026-10-20T13:07:00")
    gov.lambda_handler({"action": "tick"}, Context())
    m2 = state_of(w)["meter"]
    check(m2["reads"] == 2 and not m2["last_reconcile"] and 0.9 <= m2["last_window_h"] <= 1.1, "an hour later: a one-hour incremental window")
    check(m2["mtd"]["justhodl-alpha"] > m["mtd"]["justhodl-alpha"], "the increment is added")
    at("2026-10-20T13:30:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(not out["meter"]["ran"] and state_of(w)["meter"]["reads"] == 2, "23 minutes later: no read (meter_interval_h)")
    check("fuse" in out and out["fuse"].get("checked") in (True, False), "the fuse path still runs")
    gov.now_utc = lambda: PINNED


def test_engine_cap_shuts_an_engine_down_and_only_release_cap_brings_it_back():
    durations = {"justhodl-alpha": 20000000.0}                                   # ~$78 month-to-date by Oct 20, ~$0.17 an hour
    w = world(FLEET, actual=10, durations=durations)
    set_control(w)
    at("2026-10-20T12:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(out["caps"]["new"] == ["justhodl-alpha"], "alpha reached the $50 cap: %s" % json.dumps(out["caps"]["breaches"]))
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and st["ledger"]["lambda:justhodl-alpha"]["stage"] == "CAP", "held at 0 under stage CAP")
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "nothing else touched")
    msg = [m for m in w["sns"].sent if "ENGINE SHUT DOWN" in m["Subject"]]
    check(len(msg) == 1 and "release_cap" in msg[0]["Message"] and "justhodl-alpha" in msg[0]["Message"], "Khalid is told, with the exact re-enable command")
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "a plain restore (even with include_fuse) does not lift the cap")
    w["budgets"].limit = 5000
    at("2026-10-20T13:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and out["caps"]["new"] == [], "a budget raise does not lift it, and it is not re-reported")
    at("2026-11-01T00:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check("rollover" in out and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and st["ledger"]["lambda:justhodl-alpha"]["stage"] == "CAP",
          "the 1st of the month does not lift it")
    check(st["meter"]["month"] == "2026-11", "the meter starts a fresh month")
    check(st["meter"]["mtd"] == {} or all(v < 0.01 for v in st["meter"]["mtd"].values()), "month-to-date restarts at zero")
    w["lambda"].fns["justhodl-alpha"]["reserved"] = None                        # someone un-throttles it by hand
    at("2026-11-01T01:07:00")
    gov.lambda_handler({"action": "tick"}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "a hand change is re-held on the next tick (NORMAL stage drift)")
    r = gov.lambda_handler({"action": "release_cap", "function": "justhodl-alpha", "confirm": "nope"}, Context())
    check("error" in r and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "release needs confirm = function")
    r = gov.lambda_handler({"action": "release_cap", "function": "justhodl-alpha", "confirm": "justhodl-alpha", "reason": "fixed the loop"}, Context())
    st = state_of(w)
    check(r["status"] == "restored" and w["lambda"].fns["justhodl-alpha"]["reserved"] is None and "lambda:justhodl-alpha" not in st["ledger"],
          "release_cap restores the exact previous value and clears the ledger entry")
    check(st["caps"]["released"]["justhodl-alpha"]["reason"] == "fixed the loop", "the release is recorded with its reason")
    at("2026-11-01T02:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["caps"]["new"] == [] and w["lambda"].fns["justhodl-alpha"]["reserved"] is None, "after a release the cap counts from zero: a normal hour does not re-trip it")
    c = gov.lambda_handler({"action": "caps"}, Context())
    check(c["cap_usd_month"] == 50.0 and c["held"] == [] and "justhodl-alpha" in c["released"], "caps action reports")
    gov.now_utc = lambda: PINNED


def test_engine_cap_outranks_a_fuse_hold_and_per_function_overrides_apply():
    durations = {"justhodl-alpha": 20000000.0, "justhodl-gamma": 20000000.0}
    w = world(FLEET, actual=10, durations=durations)
    set_control(w, engine_caps={"justhodl-gamma": 500})
    at("2026-10-20T12:07:00")
    # alpha is already held by the fuse
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "state.json", Body=json.dumps({
        "version": core.VERSION, "month": "2026-10", "stage": "NORMAL", "stage_since": "2026-10-01T00:00:00+00:00",
        "ledger": {"lambda:justhodl-alpha": {"key": "lambda:justhodl-alpha", "lever": "lambda", "id": "justhodl-alpha",
                                             "stage": "FUSE", "before": {"reserved": None}, "status": "applied"}},
        "released": [], "ce": {}, "alerts": {}, "observations": [], "fuse": {}}).encode())
    w["lambda"].fns["justhodl-alpha"]["reserved"] = 0
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(out["caps"]["new"] == ["justhodl-alpha"] and st["ledger"]["lambda:justhodl-alpha"]["stage"] == "CAP"
          and st["ledger"]["lambda:justhodl-alpha"]["capped_from"] == "FUSE", "a fuse hold is upgraded to CAP")
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "gamma's own $500 cap is not reached")
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "include_fuse no longer releases it")
    gov.now_utc = lambda: PINNED


def test_engine_cap_monitor_mode_reports_once_and_changes_nothing():
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 20000000.0})
    set_control(w, mode="monitor")
    at("2026-10-20T12:07:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    check(out["caps"]["new"] == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"].get("reserved") is None and not w["lambda"].puts,
          "monitor mode: reported, not held")
    n = len([m for m in w["sns"].sent if "engine cap" in m["Subject"] or "ENGINE" in m["Subject"]])
    at("2026-10-20T13:07:00")
    gov.lambda_handler({"action": "tick"}, Context())
    check(len([m for m in w["sns"].sent if "engine cap" in m["Subject"] or "ENGINE" in m["Subject"]]) == n == 1, "one notice a day")
    gov.now_utc = lambda: PINNED


def test_operator_hold_is_a_cap_until_release_cap():
    w = world(FLEET, actual=10)
    set_control(w)
    r = gov.lambda_handler({"action": "hold", "function": "justhodl-gamma", "confirm": "justhodl-gamma", "reason": "retired 2026-10-20"}, Context())
    st = state_of(w)
    check(r["reserved"] == 0 and st["ledger"]["lambda:justhodl-gamma"]["stage"] == "CAP" and st["ledger"]["lambda:justhodl-gamma"]["before"]["reserved"] == 5, "hold: held at 0 under CAP, previous value kept")
    gov.lambda_handler({"action": "tick"}, Context())
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 0, "nothing automatic lifts an operator hold")
    r = gov.lambda_handler({"action": "release_cap", "function": "justhodl-gamma", "confirm": "justhodl-gamma"}, Context())
    check(r["status"] == "restored" and w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "release_cap restores the previous value")
    r = gov.lambda_handler({"action": "hold", "function": "justhodl-spend-governor", "confirm": "justhodl-spend-governor"}, Context())
    check("error" in r, "the governor cannot hold itself")


def test_cap_selftest_round_trips_the_canary():
    w = world(FLEET, actual=10)
    set_control(w)
    r = gov.lambda_handler({"action": "cap_selftest"}, Context())
    check(r["ok"] and r["held"] == 0 and r["ledger_stage"] == "CAP" and r["after"] == r["before"], "cap_selftest: held, released, restored (%s)" % json.dumps(r)[:200])
    st = state_of(w)
    check("justhodl-spend-governor-canary" not in (st.get("meter") or {}).get("mtd", {}) and "lambda:justhodl-spend-governor-canary" not in st["ledger"],
          "the self-test leaves no trace")
    r = gov.lambda_handler({"action": "cap_selftest", "function": "justhodl-alpha"}, Context())
    check("error" in r, "only the canary may be self-tested")


# ------------------------------------------------------------- v1.8.0 tests: simulated readings of every way past the cap --
import s3_live as sl  # noqa: E402


def look(hours=1.0, out_gb=0.2, **writers):
    who = [{"kind": "role", "name": "justhodl-" + n, "writes": int(usd / 1.08e-5), "reads": 0, "usd": usd} for n, usd in writers.items()]
    return {"ok": True, "hours": hours, "who": who, "usd_requests": sum(writers.values()), "gb_out": out_gb, "usd_out": out_gb * 0.09}


def with_looks(looks):
    """Each tick reads the next simulated look at the bucket's access log."""
    it = iter(looks)
    gov.sl = types.SimpleNamespace(measure=lambda *a, **k: next(it), strikes=sl.strikes, USD_WRITE=sl.USD_WRITE, USD_ARCHIVE=sl.USD_ARCHIVE)


def test_sim_write_storm_is_held_within_the_hour_and_comes_back():
    w = world(FLEET, limit=600, actual=100, daily=8.0)
    set_control(w)
    try:
        with_looks([look(alpha=0.4), look(alpha=0.5, beta=45.0), look(alpha=0.4)] + [look(alpha=0.4)] * 9)
        ticks(w, "2026-10-10T00:07:00", 1)
        check(w["lambda"].fns["justhodl-beta"]["reserved"] == 1, "an ordinary hour of writes holds nobody")
        out = ticks(w, "2026-10-10T01:07:00", 1)                       # 2.8 million writes in an hour, $45, by a function costing nothing
        st = state_of(w)
        check(out["s3_live"]["held"] == ["justhodl-beta"] and w["lambda"].fns["justhodl-beta"]["reserved"] == 0, "a write storm is held on its first look")
        check(st["ledger"]["lambda:justhodl-beta"]["stage"] == "ANOM" and st["ledger"]["lambda:justhodl-beta"]["before"]["reserved"] == 1, "held as an anomaly, previous value kept")
        check(any("bucket write storm" in m["Subject"] for m in w["sns"].sent), "a notice went out")
        ticks(w, "2026-10-10T02:07:00", 7)
        check(w["lambda"].fns["justhodl-beta"]["reserved"] == 1, "released by itself after the cooldown")
    finally:
        gov.sl, gov.now_utc = sl, (lambda: PINNED)


def test_sim_slow_write_storm_needs_two_looks():
    w = world(FLEET, limit=600, actual=100, daily=8.0)
    set_control(w)
    try:
        with_looks([look(beta=3.0), look(beta=3.0)])
        out = ticks(w, "2026-10-10T00:07:00", 1)
        check(out["s3_live"]["suspects"] == ["justhodl-beta"] and w["lambda"].fns["justhodl-beta"]["reserved"] == 1, "$3 an hour once: watched")
        out = ticks(w, "2026-10-10T01:07:00", 1)
        check(out["s3_live"]["held"] == ["justhodl-beta"], "$3 an hour twice: held")
    finally:
        gov.sl, gov.now_utc = sl, (lambda: PINNED)


def test_sim_unbilled_spend_freezes_the_fleet_before_the_bill_shows_it():
    """The bill still says $300 while $430 of downloads happened in the last hours: the month must stop now, not tomorrow."""
    w = world(FLEET, limit=600, actual=300, daily=8.0)
    set_control(w)
    try:
        with_looks([look(out_gb=1), look(out_gb=1200.0), look(out_gb=3600.0)])
        out = ticks(w, "2026-10-25T10:07:00", 1)
        check(out["stage"] == "NORMAL", "an ordinary hour changes nothing (%s)" % out["reason"])
        out = ticks(w, "2026-10-25T11:07:00", 2)
        src = out["thresholds"]["sources"]
        check(out["stage"] == "FREEZE" and src["not_billed_yet"] and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0,
              "metered but unbilled spend freezes the fleet the same hour (%s; %s)" % (out["reason"], src))
    finally:
        gov.sl, gov.now_utc = sl, (lambda: PINNED)


def test_unbilled_extra_never_counts_a_billed_dollar_twice():
    now = datetime(2026, 12, 24, 14, 0, tzinfo=timezone.utc)
    billed = {"2026-12-22": 16.7, "2026-12-23": 13.8, "2026-12-24": 0.0}
    check(core.unbilled_extra(billed, {"2026-12-22": 9.0, "2026-12-23": 8.0, "2026-12-24": 4.0}, now)[0] == 4.0, "only today's metered dollars are added")
    check(core.unbilled_extra(dict(billed, **{"2026-12-24": 6.0}), {"2026-12-24": 4.0}, now)[0] == 0.0, "nothing once the bill has caught up")
    check(core.unbilled_extra({}, {"2026-11-30": 50.0, "2026-12-01": 2.0}, datetime(2026, 12, 1, 3, tzinfo=timezone.utc))[0] == 2.0, "last month's dollars stay in last month")


def test_support_reserve_lowers_the_lines():
    now = datetime(2026, 12, 24, tzinfo=timezone.utc)
    a, b = core.thresholds(600, 236, now, 13, 4, core.merged_cfg()), core.thresholds(600, 236, now, 13, 4, core.merged_cfg({"support_month_usd": 29}))
    check(abs(a["freeze_at"] - b["freeze_at"] - 29) < 0.01 and b["brake_at"] < a["brake_at"], "the support plan's fee is kept free under the cap")


def test_residual_is_the_middle_day_not_the_cheapest():
    days = {"2026-12-%02d" % d: {"TimedStorage-ByteHrs": v} for d, v in zip(range(17, 24), (4.0, 4.1, 0.2, 4.2, 4.3, 30.0, 4.4))}
    got, src = core.residual_from_usage(days, datetime(2026, 12, 24).date(), core.merged_cfg())
    check(got == 4.2 and src == "median7", "one late day and one balloon do not set the floor (%s, %s)" % (got, src))


def test_sim_log_flood_alarm_holds_the_engine_that_writes_it():
    w = world(FLEET, limit=600, actual=100)
    set_control(w)
    w["cloudwatch"].logs_gb = {"justhodl-gamma": 38.0, "justhodl-alpha": 0.3}
    out = gov.lambda_handler({"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps({"AlarmName": gov.LOGS_ALARM, "NewStateValue": "ALARM"})}}]}, Context())
    check(out["held"] == ["justhodl-gamma"] and w["lambda"].fns["justhodl-gamma"]["reserved"] == 0 and w["lambda"].fns["justhodl-alpha"].get("reserved") is None,
          "38 GB of log in an hour: that engine is held, the others are not")
    w["cloudwatch"].logs_gb = {"justhodl-alpha": 0.3}
    check(gov.lambda_handler({"action": "logs_check"}, Context())["storms"] == [], "ordinary logging holds nobody")


def test_storm_selftest_round_trips_the_canary():
    w = world(FLEET, actual=10)
    set_control(w)
    r = gov.lambda_handler({"action": "storm_selftest"}, Context())
    st = state_of(w)
    check(r["ok"] and r["held"] == 0 and r["after"] == r["before"], "storm_selftest: held, released (%s)" % json.dumps(r)[:200])
    check(not (st.get("s3_live") or {}).get("days") and not (st["anomalies"].get("holds") or {}), "the made-up reading leaves no trace")
    check("error" in gov.lambda_handler({"action": "storm_selftest", "function": "justhodl-alpha"}, Context()), "only the canary may be self-tested")


def test_hourly_meter_asks_only_for_engines_that_ran_and_proves_it_missed_nobody():
    fleet = dict(FLEET, **{"justhodl-idle-%d" % i: {} for i in range(60)})
    w = world(fleet, actual=10, durations={"justhodl-alpha": 100000.0, "justhodl-gamma": 50000.0})
    set_control(w)
    ticks(w, "2026-10-02T00:30:00", 3)
    w["cloudwatch"].asked = []
    ticks(w, "2026-10-02T03:30:00", 1)
    check(max(w["cloudwatch"].asked) <= 3, "two engines ran, two are asked about, not %d (%s)" % (len(fleet), w["cloudwatch"].asked[:6]))
    before = state_of(w)["meter"]["mtd"]
    w["cloudwatch"].unlisted = {"justhodl-beta"}
    w["cloudwatch"].timeline = [(datetime(2026, 10, 2, 4, 0, tzinfo=timezone.utc), {"justhodl-alpha": 100000.0, "justhodl-gamma": 50000.0, "justhodl-beta": 9000000.0})]
    ticks(w, "2026-10-02T05:30:00", 1)
    m = state_of(w)["meter"]["mtd"]
    check(m.get("justhodl-beta", 0) > before.get("justhodl-beta", 0) + 0.05, "an engine the list forgot is still metered: the account total gave it away (%s)" % m.get("justhodl-beta"))
    gov.now_utc = lambda: PINNED


LOG = 'o b [24/Dec/2026:10:00:00 +0000] %s %s RID %s data/x.json "GET /x HTTP/1.1" 200 - %s 1 12 11 "-" "x" -'


class ArrivedLog:
    """An access log bucket: n files of one part of the day, each `text`, arrived `ago` minutes before now."""
    def __init__(self, now, files):
        self.now, self.files = now, files

    def get_bucket_logging(self, Bucket):
        return {"LoggingEnabled": {"TargetBucket": "logs", "TargetPrefix": "live/"}}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys, StartAfter=None):
        rows = [{"Key": Prefix + "%05d" % i, "LastModified": self.now - timedelta(minutes=ago), "Size": len(t)} for i, (ago, t) in enumerate(self.files)]
        return {"Contents": [r for r in rows if not StartAfter or r["Key"] > StartAfter][:MaxKeys], "IsTruncated": False}

    def get_object(self, Bucket, Key):
        t = self.files[int(Key[-5:])][1]
        return {"Body": types.SimpleNamespace(read=lambda: t.encode())}


def test_s3_live_prices_the_hour():
    now = datetime(2026, 12, 24, 14, 7, tzinfo=timezone.utc)
    role = "arn:aws:sts::1:assumed-role/lambda-execution-role/justhodl-loop"
    put, get = LOG % ("10.0.0.1", role, "REST.PUT.OBJECT", "-"), LOG % ("9.9.9.9", "-", "REST.GET.OBJECT", str(1024 ** 3))
    old = [(200, "\n".join([put] * 500))] * 50                              # yesterday's storm, arrived before the window
    m = sl.measure(ArrivedLog(now, [(20, "\n".join([put] * 10 + [get]))] * 100 + old), "live", now - timedelta(hours=1), now, "1", "r")
    check(m["ok"] and m["who"][0]["name"] == "justhodl-loop" and m["who"][0]["writes"] == 16000, "one part of 16 read, scaled: %s" % m["who"][:1])
    check(abs(m["who"][0]["usd"] - 16000 * 1.08e-5) < 0.001 and abs(m["gb_out"] - 1600) < 0.5 and m["top_ips"][0][0] == "9.9.9.9", "writes and downloads priced (%s GB)" % m["gb_out"])
    check(not sl.measure(ArrivedLog(now, [(20, put)] * 3), "live", now - timedelta(hours=1), now, "1", "r")["ok"], "three log files are no measurement")
    get2 = LOG % ("9.9.9.9", "-", "REST.GET.OBJECT", str(145 * 1024 ** 2))                 # 2026-12-31: one installer in a tiny file among thousands of long ones
    long_put = "\n".join([put] * 12)

    class OnePart(ArrivedLog):
        def list_objects_v2(self, Bucket, Prefix, MaxKeys, StartAfter=None):
            r = super().list_objects_v2(Bucket, Prefix, MaxKeys, StartAfter)
            return r if Prefix.endswith("-E") else dict(r, Contents=[x for x in r["Contents"] if not x["Key"].endswith("00000")])
    log, args = OnePart(now, [(20, get2)] + [(20, long_put)] * 900), ("live", now - timedelta(hours=1), now, "1", "r")       # 14:07 UTC reads part E
    small = [sl.measure(log, *args, k=200, rng=random.Random(i))["gb_out"] for i in range(200)]
    full = [sl.measure(log, *args, k=6000, rng=random.Random(i), whole=True)["gb_out"] for i in range(3)]
    check(max(small) > 60 and max(full) < 6, "0.14 GB in one line: a sixteenth of the log can make it %.0f GB, the whole log at most %.1f" % (max(small), max(full)))
    m = sl.measure(ArrivedLog(now, [(20, "\n".join([put] * 10 + [get]))] * 100), *args, k=2000, whole=True)
    check(abs(m["gb_out"] - 1600) < 0.5 and m["who"][0]["writes"] == 16000, "all 16 parts read count once each (%s GB)" % m["gb_out"])
    trip, watch = sl.strikes({"a": 11.0, "b": 6.0, "c": 6.0, "d": 1.0}, 5, 10, 1.0, {"c": (now - timedelta(hours=1)).isoformat()}, now)
    check(trip == ["a", "c"] and list(watch) == ["b"], "hard line at once, hourly line on the second look")


# ------------------------------------------------------------- v1.4.0 tests --
def ticks(w, start_iso, hours, step_h=1.0):
    """Run hourly ticks from start for `hours` hours; returns the last tick's output."""
    t0 = datetime.fromisoformat(start_iso).replace(tzinfo=timezone.utc)
    out = None
    for i in range(int(hours / step_h)):
        t = t0 + timedelta(hours=step_h * i)
        gov.now_utc = lambda t=t: t
        out = gov.lambda_handler({"action": "tick"}, Context())
    return out


def test_anomaly_baselines_survive_the_month_rollover():
    """2027-01-01 03:07 UTC (#236): the first metered window of January held justhodl-symdir (2,359 invocations) and
    justhodl-edgar-insiders (1,869) with baseline_days 0, because meter() cleared the daily record with the month and
    every engine was measured against the 600-invocation floor. The 14-day record is not a month's figure: it stays."""
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 100000.0, "justhodl-gamma": 50000.0})
    set_control(w)
    ticks(w, "2026-10-02T00:30:00", 72)                                  # three quiet days of baseline (as the sentinel test)
    st = state_of(w)
    before = sorted(st["meter"]["daily"])
    check(len(before) >= 3 and st["meter"]["month"] == "2026-10", "a daily record exists before the rollover: %s" % before)
    out = ticks(w, "2026-11-01T00:07:00", 1)
    st = state_of(w)
    check("rollover" in out and st["meter"]["month"] == "2026-11", "the month rolled over and the meter restarted")
    after = sorted(st["meter"]["daily"])
    check(set(before) <= set(after), "the daily record survived the rollover: before %s, after %s" % (before, after))
    base = core.anomaly_baselines(st["meter"]["daily"], "2026-11-01", 14)
    check("justhodl-alpha" in base and base["justhodl-alpha"][2] >= 3, "the anomaly baseline on the 1st still has its days: %s" % str(base.get("justhodl-alpha")))
    out = ticks(w, "2026-11-01T01:07:00", 1)
    st = state_of(w)
    check(not (st.get("anomalies") or {}).get("suspects") and w["lambda"].fns["justhodl-alpha"].get("reserved") is None,
          "an ordinary engine on the 1st of the month is not a suspect")


def wiped_world():
    """January 1 2027 as it was after the month change: an engine with 1,000 runs an hour every day, and a guard that forgot every day before this morning."""
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 200000.0, "justhodl-gamma": 50000.0})
    set_control(w)
    w["cloudwatch"].runs.append((datetime(2026, 1, 1, tzinfo=timezone.utc), {"justhodl-alpha": 1000.0}))
    ticks(w, "2026-11-01T14:07:00", 1)
    st = state_of(w)
    st["meter"]["daily"] = {"2026-11-01": {"justhodl-alpha": [1000.0, 0.01]}}
    st["meter"].pop("read_back_day", None)
    w["s3"].objects["spend-governor/state.json"] = json.dumps(st).encode()
    return w


def test_a_lost_record_of_normal_days_is_read_back_and_a_busy_hour_is_not_a_storm():
    """2027-01-01 16:07 UTC: 654 runs for 3 cents held the symbol engine a second time, "0 days of history": v1.9.2 kept the record from then on, but December's was gone."""
    w = wiped_world()
    out = ticks(w, "2026-11-01T15:07:00", 3)
    st = state_of(w)
    days = sorted(d for d in st["meter"]["daily"] if d < "2026-11-01")
    check(len(days) == 14 and days[0] == "2026-10-18" and days[-1] == "2026-10-31", "fourteen whole days read back: %s" % days)
    check(st["meter"]["daily"]["2026-10-31"]["justhodl-alpha"][0] == 24000.0 and st["meter"]["daily"]["2026-10-31"]["justhodl-gamma"][0] == 240.0, "every engine's own runs of each day, not only one engine's")
    check(st["meter"]["daily"]["2026-11-01"]["justhodl-alpha"][0] >= 1000.0, "today's record is left alone")
    check(not st["ledger"] and not (st.get("anomalies") or {}).get("suspects") and out["anomalies"]["found"] == 0, "1,000 runs an hour, three looks in a row: a normal day, nothing held")
    a = len([k for k in w["s3"].objects if "normal-days-read-back" in k])
    ticks(w, "2026-11-01T18:07:00", 2)
    check(a == 2 and len([k for k in w["s3"].objects if "normal-days-read-back" in k]) == a, "read back once after the loss (and once by the first look ever), not every hour")


def test_a_real_runaway_is_still_held_after_the_read_back():
    w = wiped_world()
    ticks(w, "2026-11-01T15:07:00", 1)
    w["cloudwatch"].runs.append((datetime(2026, 11, 1, 15, 0, tzinfo=timezone.utc), {"justhodl-alpha": 90000.0}))
    out = ticks(w, "2026-11-01T16:07:00", 1)
    check(out["anomalies"]["suspects"] == ["justhodl-alpha"], "90,000 runs in an hour against 24,000 a day: suspected at the first look")
    out = ticks(w, "2026-11-01T17:07:00", 1)
    check(out["anomalies"]["held"] == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "and held at the second, by its number of runs alone")
    w = wiped_world()
    ticks(w, "2026-11-01T15:07:00", 1)
    w["cloudwatch"].timeline.append((datetime(2026, 11, 1, 15, 0, tzinfo=timezone.utc), {"justhodl-alpha": 400000000.0, "justhodl-gamma": 50000.0}))
    out = ticks(w, "2026-11-01T16:07:00", 1)
    check("justhodl-alpha" in out["anomalies"]["held"] + out["anomalies"]["capped"], "a dear hour is held at the first look, as before")


def test_when_the_days_cannot_be_read_back_the_guard_goes_on_with_its_floor():
    w = wiped_world()
    real = gov.days_read_back
    try:
        gov.days_read_back = lambda *a: (_ for _ in ()).throw(cerr("Throttling"))
        ticks(w, "2026-11-01T15:07:00", 1)
        out = ticks(w, "2026-11-01T16:07:00", 1)
    finally:
        gov.days_read_back = real
    check(out["anomalies"]["held"] == ["justhodl-alpha"], "no record and no CloudWatch: the floor of 600 still guards, as for an unknown engine")


def test_a_false_alarm_is_taken_off_the_months_count_and_nothing_else_is():
    w = wiped_world()
    gov.lambda_handler({"action": "anomaly_selftest"}, Context())
    st = state_of(w)
    st["anomalies"] = {"month": "2026-11", "holds": {"justhodl-alpha": 2, "justhodl-gamma": 1}, "suspects": {}}
    w["s3"].objects["spend-governor/state.json"] = json.dumps(st).encode()
    check("error" in gov.lambda_handler({"action": "release_anomaly", "function": "justhodl-alpha"}, Context()), "without a reason nothing is taken off")
    r = gov.lambda_handler({"action": "release_anomaly", "function": "justhodl-alpha", "false_alarm": "no record of normal days", "holds": 5}, Context())
    st = state_of(w)
    check(r.get("taken_off") == 2 and r.get("holds_left") == 0 and st["anomalies"]["holds"] == {"justhodl-gamma": 1}, "both false holds are off, the other engine's stays: %s" % r)
    check(any("anomaly-false-alarm" in k for k in w["s3"].objects), "written down with its reason")
    check("error" in gov.lambda_handler({"action": "release_anomaly", "function": "justhodl-alpha", "false_alarm": "again"}, Context()), "nothing left to take off")
    gov.lambda_handler({"action": "hold", "function": "justhodl-gamma", "confirm": "justhodl-gamma", "reason": "test"}, Context())
    r = gov.lambda_handler({"action": "release_anomaly", "function": "justhodl-gamma", "false_alarm": "no"}, Context())
    check("error" in r and w["lambda"].fns["justhodl-gamma"]["reserved"] == 0 and state_of(w)["anomalies"]["holds"] == {"justhodl-gamma": 1}, "an engine under CAP is out of its reach")


def test_anomaly_sentinel_holds_a_storm_for_a_cooldown_then_releases_and_the_third_time_is_permanent():
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 100000.0, "justhodl-gamma": 50000.0})   # ~$0.02/day each
    set_control(w)
    ticks(w, "2026-10-02T00:30:00", 72)                                   # three quiet days of baseline
    st = state_of(w)
    base = core.anomaly_baselines(st["meter"]["daily"], "2026-10-05", 14)
    check("justhodl-alpha" in base and base["justhodl-alpha"][2] >= 2 and base["justhodl-alpha"][1] < 0.05, "baseline built from the daily record: %s" % str(base.get("justhodl-alpha")))
    check(not st["ledger"] and not (st.get("anomalies") or {}).get("suspects"), "quiet days: nothing suspected")
    storm = lambda when, per_h: w["cloudwatch"].timeline.append((datetime.fromisoformat(when).replace(tzinfo=timezone.utc), {"justhodl-alpha": per_h, "justhodl-gamma": 50000.0}))
    storm("2026-10-04T23:30:00", 200000000.0)                                   # ~$1.67 an hour, 80x its normal day
    out = ticks(w, "2026-10-05T00:30:00", 1)
    check(out["anomalies"]["suspects"] == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"].get("reserved") is None, "first anomalous window: suspect only")
    out = ticks(w, "2026-10-05T01:30:00", 1)
    st = state_of(w)
    e = st["ledger"].get("lambda:justhodl-alpha") or {}
    check(out["anomalies"]["held"] == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and e.get("stage") == "ANOM",
          "second window in a row: held at 0 under ANOM")
    check(e.get("release_after") and e.get("hold_no") == 1, "cooldown recorded")
    check(any("anomaly" in m["Subject"] for m in w["sns"].sent) and "release_anomaly" in [m for m in w["sns"].sent if "anomaly" in m["Subject"]][0]["Message"], "Khalid told, with the release command")
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "a normal engine is untouched")
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "a plain restore does not lift an anomaly hold")
    storm("2026-10-05T01:30:00", 100000.0)                                      # the storm stops (it is held anyway)
    out = ticks(w, "2026-10-05T03:30:00", 1)
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0, "still held inside the cooldown")
    out = ticks(w, "2026-10-05T08:30:00", 1)
    st = state_of(w)
    check(out["anomaly_releases"] and w["lambda"].fns["justhodl-alpha"]["reserved"] is None and "lambda:justhodl-alpha" not in st["ledger"],
          "released by itself after the cooldown, to the previous concurrency")
    check(any("released" in m["Subject"] for m in w["sns"].sent), "the release is reported")
    ticks(w, "2026-10-05T09:30:00", 15)                                        # a quiet rest of the day
    # second storm: a hard window (>= $5) trips at once
    storm("2026-10-05T23:30:00", 1000000000.0)                                  # ~$8 an hour
    out = ticks(w, "2026-10-06T00:30:00", 1)
    st = state_of(w)
    check(out["anomalies"]["held"] == ["justhodl-alpha"] and st["ledger"]["lambda:justhodl-alpha"]["hold_no"] == 2, "a >= $5 window is held immediately (hold 2)")
    r = gov.lambda_handler({"action": "release_anomaly", "function": "justhodl-alpha"}, Context())
    check(r.get("released") and w["lambda"].fns["justhodl-alpha"]["reserved"] is None, "release_anomaly lifts it early")
    out = ticks(w, "2026-10-06T01:30:00", 1)
    st = state_of(w)
    e = st["ledger"]["lambda:justhodl-alpha"]
    check(out["anomalies"]["capped"] == ["justhodl-alpha"] and e["stage"] == "CAP" and e.get("capped_from") == "ANOM" and w["lambda"].fns["justhodl-alpha"]["reserved"] == 0,
          "third hold in a month is permanent (CAP)")
    out = ticks(w, "2026-10-06T02:30:00", 10)
    check(w["lambda"].fns["justhodl-alpha"]["reserved"] == 0 and not out.get("anomaly_releases"), "no cooldown release for a CAP")
    r = gov.lambda_handler({"action": "release_cap", "function": "justhodl-alpha", "confirm": "justhodl-alpha", "reason": "fixed"}, Context())
    check(r.get("status") == "restored" and w["lambda"].fns["justhodl-alpha"]["reserved"] is None, "only release_cap lifts it")
    gov.now_utc = lambda: PINNED


def test_anomaly_sentinel_respects_a_busy_engines_own_baseline_and_reports_error_storms():
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 20000000.0})          # a busy engine, ~$4/day every day
    set_control(w)
    ticks(w, "2026-10-02T00:30:00", 72)
    st = state_of(w)
    check(not st["ledger"] and not (st.get("anomalies") or {}).get("suspects"), "a consistently busy engine is its own normal: no anomaly")
    w["cloudwatch"].timeline.append((datetime(2026, 10, 4, 23, 30, tzinfo=timezone.utc), {"justhodl-alpha": 40000000.0}))   # 2x: inside 3x its day
    out = ticks(w, "2026-10-05T00:30:00", 2)
    check(not out["anomalies"]["held"] and not out["anomalies"]["suspects"], "doubling is not an anomaly (limit is 3x a normal day)")
    gov.now_utc = lambda: PINNED


def test_anomaly_selftest_round_trips_the_canary():
    w = world(FLEET, actual=10)
    set_control(w)
    r = gov.lambda_handler({"action": "anomaly_selftest"}, Context())
    check(r["ok"] and r["held"] == 0 and r["ledger_stage"] == "ANOM" and r["after"] == r["before"], "anomaly_selftest: detected, held, released, restored (%s)" % json.dumps(r)[:200])
    st = state_of(w)
    check("lambda:justhodl-spend-governor-canary" not in st["ledger"] and not (st.get("anomalies") or {}).get("holds"), "no trace left")


def test_anomaly_monitor_mode_changes_nothing():
    w = world(FLEET, actual=10, durations={"justhodl-alpha": 100000.0})
    set_control(w, mode="monitor")
    ticks(w, "2026-10-02T00:30:00", 48)
    w["cloudwatch"].timeline.append((datetime(2026, 10, 3, 23, 30, tzinfo=timezone.utc), {"justhodl-alpha": 1000000000.0}))
    out = ticks(w, "2026-10-04T00:30:00", 1)
    check(out["anomalies"]["held"] == ["justhodl-alpha"] and w["lambda"].fns["justhodl-alpha"].get("reserved") is None and not w["lambda"].puts,
          "monitor mode reports the hold it would make and writes nothing")
    gov.now_utc = lambda: PINNED



# ------------------------------------------------------------- v1.5.0 tests --
import storage_fuse as sf  # noqa: E402

GB = 1024.0 ** 3


def storage_world(points, meter_daily=None, mode="enforce"):
    """A fleet with the live bucket's daily metrics {day: gb or (gb, objects)} and a meter daily record injected."""
    w = world(FLEET, actual=10)
    set_control(w, mode=mode)
    for day, v in points.items():
        g, n = (v if isinstance(v, tuple) else (v, 4000000))
        w["cloudwatch"].storage[day] = {"StandardStorage": g * GB * 0.8, "StandardIAStorage": g * GB * 0.2, "objects": n}
    st = gov.new_state(gov.now_utc())
    st["month"] = "2026-10"
    st["meter"] = {"month": "2026-10", "daily": meter_daily or {}, "mtd": {fn: 0.5 for fn in (meter_daily or {}).get(max(meter_daily or ["x"]), {})}}
    w["s3"].put_object(Bucket="b", Key=gov.PREFIX + "state.json", Body=json.dumps(st).encode())
    return w


def test_storage_fuse_levels_are_pure_logic():
    cfg = core.merged_cfg(None)
    base = {"2026-10-18": {"gb": 1000.0, "objects": 4000000}}
    quiet = sf.assess(dict(base, **{"2026-10-19": {"gb": 1040.0, "objects": 4050000}}), cfg, {})
    warn = sf.assess(dict(base, **{"2026-10-19": {"gb": 1160.0, "objects": 4000000}}), cfg, {})
    trip = sf.assess(dict(base, **{"2026-10-19": {"gb": 1600.0, "objects": 4000000}}), cfg, {})
    objs = sf.assess(dict(base, **{"2026-10-19": {"gb": 1000.0, "objects": 6500000}}), cfg, {})
    two = sf.assess(dict(base, **{"2026-10-19": {"gb": 1160.0, "objects": 4000000}}), cfg, {"warn_days": ["2026-10-18"]})
    second = sf.assess(dict(base, **{"2026-10-19": {"gb": 1600.0, "objects": 4000000}}), cfg, {"trip_days": ["2026-10-18"]})
    check([quiet["level"], warn["level"], trip["level"], objs["level"], two["level"], second["level"]] == [None, "warn", "trip", "trip", "trip", "second"],
          "assess: quiet / warn / trip / objects trip / two warns = trip / trip after trip = second")
    check(warn["delta_gb"] == 160.0 and warn["delta_pct"] == 16.0 and trip["delta_pct"] == 60.0, "deltas computed in GB and percent")
    check(sf.assess({"2026-10-19": {"gb": 1.0}}, cfg, {})["level"] is None, "one point: no verdict")
    daily = {"2026-10-19": {"justhodl-beta": [500.0, 3.0], "justhodl-alpha": [10.0, 0.1], "justhodl-spend-governor": [24.0, 9.0], "justhodl-held": [900.0, 5.0]}}
    check(sf.pick_writers(daily, "2026-10-19", {"justhodl-spend-governor"}, {"justhodl-held"}, 2) == ["justhodl-beta", "justhodl-alpha"],
          "pick_writers: hottest by cost, never exempt, never already held")
    check(sf.pick_writers(daily, "2026-10-20", {"justhodl-spend-governor"}, set(), 1) == ["justhodl-held"], "a day without a record falls back to the latest earlier one")
    check(sf.s3_usd_by_day({"d": [("Amazon Simple Storage Service", "3.5"), ("AWS Lambda", "9")]}) == {"d": 3.5}, "S3 service line extracted")
    check(sf.storage_days([("d", "StandardStorage", GB), ("d", "StandardIAStorage", GB), ("d", "NumberOfObjects", 7)]) == {"d": {"gb": 2.0, "objects": 7}},
          "storage types summed, objects kept")


def test_storage_fuse_holds_the_hottest_writer_then_suspends_versioning_on_a_second_strike():
    daily = {"2026-10-19": {"justhodl-beta": [500.0, 3.0], "justhodl-alpha": [10.0, 0.1], "justhodl-gamma": [50.0, 0.4]},
             "2026-10-20": {"justhodl-beta": [600.0, 3.5], "justhodl-alpha": [10.0, 0.1], "justhodl-gamma": [50.0, 0.4]}}
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": 1600.0}, daily)
    at("2026-10-20T06:30:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    s = out["storage"]
    check(s["ran"] and s["assessment"]["level"] == "trip" and s["held"] == ["justhodl-beta"], "600 GB in a day: trip, the hottest writer is held (%s)" % json.dumps(s)[:160])
    check(st["ledger"]["lambda:justhodl-beta"]["stage"] == "CAP" and w["lambda"].fns["justhodl-beta"]["reserved"] == 0 and st["ledger"]["lambda:justhodl-beta"].get("storage_fuse"),
          "held under CAP at concurrency 0, tagged storage_fuse")
    check(w["s3"].versioning == "Enabled" and any("STORAGE FUSE" in m["Subject"] for m in w["sns"].sent), "first strike: versioning untouched, notice sent")
    ev = [k for k in w["s3"].objects if "-storage-fuse.json" in k]
    check(len(ev) == 1, "storage-fuse event recorded")
    out2 = gov.lambda_handler({"action": "tick"}, Context())
    check(out2["storage"] == {"ran": False, "reason": "not due"}, "once a day")
    # next day: still growing -> second strike
    w["cloudwatch"].storage["2026-10-20"] = {"StandardStorage": 2200.0 * GB, "StandardIAStorage": 0.0, "objects": 4000000}
    at("2026-10-21T06:30:00")
    out3 = gov.lambda_handler({"action": "tick"}, Context())
    s3 = out3["storage"]
    check(s3["assessment"]["level"] == "second" and s3["versioning"]["suspended"] and w["s3"].versioning == "Suspended",
          "second strike: versioning suspended (%s)" % json.dumps(s3.get("versioning")))
    check(set(s3["held"]) == {"justhodl-alpha", "justhodl-gamma"}, "the next hottest writers are held (beta already held)")
    r = gov.lambda_handler({"action": "storage_restore"}, Context())
    check("error" in r and w["s3"].versioning == "Suspended", "storage_restore needs the confirm word")
    r = gov.lambda_handler({"action": "storage_restore", "confirm": "versioning", "reason": "fixed"}, Context())
    check(r["after"] == "Enabled" and w["s3"].versioning == "Enabled", "storage_restore re-enables versioning")
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-beta"]["reserved"] == 0, "a storage-fuse hold is a CAP: only release_cap lifts it")
    r = gov.lambda_handler({"action": "release_cap", "function": "justhodl-beta", "confirm": "justhodl-beta"}, Context())
    check(r["status"] == "restored" and w["lambda"].fns["justhodl-beta"]["reserved"] == 1, "release_cap restores the writer")
    gov.now_utc = lambda: PINNED


def test_storage_warn_reports_only_and_two_warn_days_trip():
    daily = {"2026-10-19": {"justhodl-beta": [500.0, 3.0]}, "2026-10-20": {"justhodl-beta": [500.0, 3.0]}}
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": 1160.0}, daily)
    at("2026-10-20T06:30:00")
    out = gov.lambda_handler({"action": "tick"}, Context())
    st = state_of(w)
    check(out["storage"]["assessment"]["level"] == "warn" and "lambda:justhodl-beta" not in st["ledger"] and w["s3"].versioning == "Enabled",
          "160 GB in a day: reported, nothing held")
    check(any("storage:" in m["Subject"] for m in w["sns"].sent) and any("-storage-growth.json" in k for k in w["s3"].objects), "warn notice + event")
    w["cloudwatch"].storage["2026-10-20"] = {"StandardStorage": 1330.0 * GB, "StandardIAStorage": 0.0, "objects": 4000000}
    at("2026-10-21T06:30:00")
    out2 = gov.lambda_handler({"action": "tick"}, Context())
    check(out2["storage"]["assessment"]["level"] == "trip" and out2["storage"]["held"] == ["justhodl-beta"], "a second warn day in a row trips")
    gov.now_utc = lambda: PINNED


def test_storage_check_waits_for_the_metric_and_runs_once_a_day():
    w = storage_world({"2026-10-18": 1000.0}, {})
    at("2026-10-20T03:30:00")
    check(gov.lambda_handler({"action": "tick"}, Context())["storage"] == {"ran": False, "reason": "not due"}, "before 05:00 UTC: not due")
    at("2026-10-20T05:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(not s["ran"] and s["reason"].startswith("no point for 2026-10-19"), "yesterday's metric not in yet: retry next tick")
    w["cloudwatch"].storage["2026-10-19"] = {"StandardStorage": 1005.0 * GB, "StandardIAStorage": 0.0, "objects": 4010000}
    at("2026-10-20T06:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["ran"] and s["assessment"]["level"] is None and s["s3_usd_yesterday"] == 1.0, "quiet day: ran, no level, S3 line read")
    st = state_of(w)
    check(st["storage"]["day"] == "2026-10-20" and "2026-10-19" in st["storage"]["days"], "day recorded")
    r = gov.lambda_handler({"action": "storage_check"}, Context())
    check(r["ran"] and r["assessment"]["day"] == "2026-10-19" and state_of(w)["storage"]["day"] == "2026-10-20", "storage_check (dry) evaluates without recording")
    r = gov.lambda_handler({"action": "storage_selftest"}, Context())
    check(r["ok"] and r["scenarios"]["second"] == "second" and r["live"]["versioning"] == "Enabled", "storage_selftest: scenarios + live read (%s)" % json.dumps(r)[:120])
    gov.now_utc = lambda: PINNED


def test_storage_check_waits_for_a_complete_day_not_a_half_landed_one():
    """v1.5.2 (2026-10-23): the live read of 2026-10-21 at 05:07 UTC held one storage type (173.7 GB) and no object count
    against a 1,040 GB bucket - assessed as -864 GB, which would have hidden a real +500 GB day.  A partial day waits."""
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": 1010.0}, {})
    w["cloudwatch"].storage["2026-10-20"] = {"StandardIAStorage": 173.7 * GB}          # one type, no objects yet
    at("2026-10-21T05:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(not s["ran"] and s["reason"].startswith("partial point for 2026-10-20") and "object count" in s["reason"] and "1 of 2 storage types" in s["reason"],
          "half-landed day: not assessed, retry next tick (%s)" % s["reason"])
    check(state_of(w)["storage"].get("day") != "2026-10-21" and "2026-10-20" not in (state_of(w)["storage"].get("days") or {}), "nothing recorded for the partial day")
    w["cloudwatch"].storage["2026-10-20"]["objects"] = 4000000                           # objects in, a type still missing
    at("2026-10-21T06:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(not s["ran"] and "1 of 2 storage types" in s["reason"] and "object count" not in s["reason"], "object count in, a storage type still missing: wait")
    w["cloudwatch"].storage["2026-10-20"]["StandardStorage"] = 1600.0 * GB                # the full day: a real +764 GB
    at("2026-10-21T07:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["ran"] and s["assessment"]["day"] == "2026-10-20" and s["assessment"]["level"] == "trip" and round(s["assessment"]["delta_gb"]) == 764,
          "complete day assessed: the growth is seen (%s)" % json.dumps(s["assessment"])[:160])
    check(sf.partial_reason(sf.coverage([("d", "StandardStorage", GB), ("d", "NumberOfObjects", 1)]), "d") is None, "a lone complete day is complete")
    check(sf.partial_reason({}, "d").startswith("no point for d"), "no point at all keeps the old reason")
    r = gov.lambda_handler({"action": "storage_selftest"}, Context())
    check(r["ok"] and r["live"]["partial"] == {}, "storage_selftest reports no partial day once all have landed")
    gov.now_utc = lambda: PINNED


def test_storage_service_spend_alert_once_a_day():
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": 1001.0}, {})
    w["ce"].s3_usd = {"2026-10-19": 12.25}
    w["ce"].services = {"2026-10-19": {"Amazon SageMaker": 7.5, "Amazon DynamoDB": 0.3}}
    at("2026-10-20T06:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    over = {x[0]: x[1] for x in s["services_over_line"]}
    check(s["s3_usd_yesterday"] == 12.25 and over == {"Amazon Simple Storage Service": 12.25, "Amazon SageMaker": 7.5},
          "S3 over $10 and SageMaker over $2 are the services over their lines (%s)" % json.dumps(s["services_over_line"]))
    check(any("service spend" in m["Subject"] for m in w["sns"].sent) and any("-service-spend.json" in k for k in w["s3"].objects), "reported with an event")
    n = len(w["sns"].sent)
    gov.lambda_handler({"action": "storage_check", "dry": False}, Context())
    check(len(w["sns"].sent) == n, "once a day")
    cfg = core.merged_cfg(None)
    check(sf.service_breaches({"AWS Lambda": 3.0, "Tax": 50.0, "Amazon Route 53": 6.0}, cfg) == [("Amazon Route 53", 6.0, 5.0)],
          "unknown services use the 'other' line, tax is skipped, Lambda under its line")
    gov.now_utc = lambda: PINNED


def test_storage_fuse_monitor_mode_changes_nothing():
    daily = {"2026-10-19": {"justhodl-beta": [500.0, 3.0]}}
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": 1700.0}, daily, mode="monitor")
    at("2026-10-20T06:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["assessment"]["level"] == "trip" and not w["lambda"].puts and w["s3"].versioning == "Enabled" and any("[monitor]" in m["Subject"] for m in w["sns"].sent),
          "monitor mode: reports the trip, holds nothing")
    gov.now_utc = lambda: PINNED

# ------------------------------------------------------------- v1.7.0 who wrote the files --
import random  # noqa: E402
import storage_writers as sw  # noqa: E402

LAMBDA_ARN = "arn:aws:sts::857687956942:assumed-role/lambda-execution-role/%s"
RUNNER_ARN = "arn:aws:iam::857687956942:user/github-actions-justhodl"


def log_line(who, op, key, status="200", size="100", uri="PUT /x HTTP/1.1"):
    uri = "-" if op.startswith("BATCH.") else '"%s"' % uri              # as S3 writes a batch delete's lines
    return 'ownerid live [19/Oct/2026:06:00:01 +0000] 1.2.3.4 %s REQ1 %s %s %s %s - - %s 12 11 "-" "Boto3" - HOST= SigV4 TLS AuthHeader live.s3 TLSv1.3 - -' % (
        who, op, key, uri, status, size)


class LogS3(FakeS3):
    """The live bucket with an access log: `files` {log key: text}, `versions` {key: rows kept}."""
    def __init__(self, base, files, versions=None, logging=True, broken=False):
        super().__init__()
        self.objects, self.files, self.versions, self.logging, self.broken = base.objects, files, versions or {}, logging, broken

    def get_bucket_logging(self, Bucket):
        return {"LoggingEnabled": {"TargetBucket": "logs", "TargetPrefix": "live/"}} if self.logging else {}

    def list_objects_v2(self, Bucket, Prefix, StartAfter="", MaxKeys=1000):
        keys = sorted(k for k in self.files if k.startswith(Prefix) and k > StartAfter)
        return {"Contents": [{"Key": k, "Size": len(self.files[k])} for k in keys[:7]], "IsTruncated": len(keys) > 7}

    def get_object(self, Bucket, Key):
        if Bucket == "logs":
            if self.broken:
                raise cerr("AccessDenied")
            return {"Body": types.SimpleNamespace(read=lambda: self.files[Key].encode())}
        return super().get_object(Bucket, Key)

    def list_object_versions(self, Bucket, Prefix, MaxKeys):
        n = self.versions.get(Prefix, 1)
        return {"Versions": [{"Key": Prefix}] * n + [{"Key": Prefix + "-longer"}] * 3}


def day_log(rows, day="2026-10-19", small=400, per=500):
    """rows [(who, op, count, key prefix)]: each in its own big file, plus `small` one-line files of quiet engines."""
    rng, out = random.Random(5), {}

    def put(text):
        out["live/857687956942/us-east-1/justhodl-dashboard-live/%s/%s-00-00-00-%016X" % (day.replace("-", "/"), day, rng.getrandbits(64))] = text
    for who, op, n, pre in rows:
        for i in range(0, n, per):
            put("\n".join(log_line(who, op, "%s%d" % (pre, j)) for j in range(i, min(n, i + per))))
    for i in range(small):
        put(log_line(LAMBDA_ARN % "justhodl-gamma", "REST.PUT.OBJECT", "quiet/%d" % i))
    return out


def writers_world(rows, versions=None, objects=2500000, **kw):
    daily = {"2026-10-19": {"justhodl-beta": [500.0, 3.0], "justhodl-alpha": [10.0, 0.1]}}      # beta costs the most
    w = storage_world({"2026-10-18": 1000.0, "2026-10-19": (1010.0, 4000000 + objects)}, daily, mode=kw.pop("mode", "enforce"))
    w["s3"] = LogS3(w["s3"], day_log(rows), versions, **kw)
    at("2026-10-20T06:30:00")
    return w


def event_doc(w, name):
    return json.loads(w["s3"].objects[[k for k in w["s3"].objects if k.endswith(name)][-1]])


def test_storage_log_lines_are_read_right():
    text = "\n".join([
        log_line(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", "data/a%2520b.json", size="2048"),
        log_line(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", "data/x.json", status="503"),
        log_line(LAMBDA_ARN % "justhodl-alpha", "REST.GET.OBJECT", "data/x.json"),
        log_line(RUNNER_ARN, "BATCH.DELETE.OBJECT", "data/x.json", status="204", size="-"),
        log_line(RUNNER_ARN, "REST.DELETE.OBJECT", "data/x.json", status="204", size="-", uri="DELETE /x?versionId=abc HTTP/1.1"),
        log_line("-", "REST.PUT.OBJECT", "y"), "rubbish"])
    got = list(sw.parse(text))
    check([g[:2] for g in got] == [("role", "justhodl-alpha"), ("user", "github-actions-justhodl"), ("other", "another AWS identity")] and got[0][4] == 2048,
          "writes and delete markers counted; reads, failures and removals of old copies are not")


def test_storage_log_list_is_read_without_the_xml_parser():
    xml = ('<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>live/a-0A</Key><LastModified>x</LastModified>'
           '<ETag>&quot;1&quot;</ETag><Size>12</Size></Contents><Contents><Key>live/a-0B</Key><ETag>e</ETag><Size>7</Size></Contents></ListBucketResult>')
    check(sw.rows_of(xml) == ([("live/a-0A", 12), ("live/a-0B", 7)], True) and sw.rows_of("<ListBucketResult></ListBucketResult>") == ([], False), "keys, sizes and more-to-come")


def test_storage_sample_weighs_bursts_right():
    truth = {"big": 60000, "quiet": 20000}
    errs = []
    for seed in range(12):
        rng = random.Random(seed)
        sm = sw.Sampler(300, rng)
        files = {}
        for i in range(120):
            files["big%d" % i] = ("big", 500)
        for i in range(20000):
            files["q%d" % i] = ("quiet", 1)
        for k, (_w, n) in files.items():
            sm.add(k, n * 700 + rng.randrange(300))
        est = {"big": 0.0, "quiet": 0.0}
        for k, wt in sm.picked():
            est[files[k][0]] += files[k][1] * wt
        errs.append(est["big"] / sum(est.values()))
        check(len(sm.picked()) == 300, "seed %d: 300 of 20,120 log files read" % seed) if seed == 0 else None
    check(max(abs(e - 0.75) for e in errs) < 0.08, "a burst in 120 big log files among 20,000 small ones reads as 75%% of the day (%s)" % [round(e, 2) for e in errs])
    few = sw.Sampler(300, random.Random(1))
    for i in range(10):
        few.add("k%d" % i, 10)
    check(sorted(few.picked()) == [("k%d" % i, 1.0) for i in range(10)], "a small day is read whole, weight 1")


def test_storage_fuse_holds_the_engine_that_wrote_not_the_dearest():
    w = writers_world([(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", 9000, "idx/"), (LAMBDA_ARN % "justhodl-alpha", "BATCH.DELETE.OBJECT", 5000, "idx/"),
                       (LAMBDA_ARN % "justhodl-beta", "REST.PUT.OBJECT", 1500, "sym/")])
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["assessment"]["level"] == "trip" and s["held"] == ["justhodl-alpha"], "the engine that wrote the files is held, not the one that costs the most (%s)" % s["held"])
    check(w["lambda"].fns["justhodl-beta"]["reserved"] == 1 and state_of(w)["ledger"]["lambda:justhodl-alpha"]["stage"] == "CAP", "the dearest engine keeps running")
    ev = event_doc(w, "-storage-fuse.json")
    ev = ev.get("detail") or ev
    text = json.dumps(ev)
    check('"how": "written"' in text and "justhodl-alpha" in text and '"verdict": "hold"' in text, "the event says who wrote what and how it was told")
    check(any("Who wrote the day's new files" in m["Message"] and "justhodl-alpha" in m["Message"] for m in w["sns"].sent), "so does the notice")
    gov.now_utc = lambda: PINNED


def test_storage_fuse_ignores_rewrites_that_add_nothing():
    full = {"sym/%d" % i: 11 for i in range(9000)}
    w = writers_world([(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", 4000, "idx/"), (LAMBDA_ARN % "justhodl-beta", "REST.PUT.OBJECT", 9000, "sym/")], full)
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    seen = {x["writer"]: x for x in s["writers"]["seen"]}
    check(s["held"] == ["justhodl-alpha"] and seen["justhodl-beta"]["files"] == 0 and seen["justhodl-beta"]["writes"] == 9000,
          "9,000 rewrites of files already at ten old copies add nothing: the 4,000 new files decide")
    gov.now_utc = lambda: PINNED


def test_storage_fuse_names_a_writer_that_is_not_an_engine_and_holds_nothing():
    w = writers_world([(RUNNER_ARN, "REST.PUT.OBJECT", 9000, "seed/"), (LAMBDA_ARN % "justhodl-beta", "REST.PUT.OBJECT", 500, "sym/")])
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["assessment"]["level"] == "trip" and s["held"] == [] and not w["lambda"].puts, "a workflow wrote it: no engine is held in its place")
    check(s["writers"]["seen"][0]["writer"] == "github-actions-justhodl" and s["writers"]["seen"][0]["verdict"] == "not an engine", "and it is named")
    w["cloudwatch"].storage["2026-10-20"] = {"StandardStorage": 1011.0 * GB, "StandardIAStorage": 0.0, "objects": 9500000}
    w["s3"].files.update(day_log([(RUNNER_ARN, "REST.PUT.OBJECT", 9000, "seed2/")], "2026-10-20"))
    at("2026-10-21T06:30:00")
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["assessment"]["level"] == "second" and s["versioning"]["suspended"], "a second day still stops new old copies")
    gov.now_utc = lambda: PINNED


def test_storage_fuse_falls_back_to_cost_when_the_day_cannot_be_measured():
    rows = [(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", 9000, "idx/")]
    for kw, word in (({"logging": False}, "keeps no access log"), ({"broken": True}, "could be read")):
        w = writers_world(rows, **kw)
        s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
        check(s["held"] == ["justhodl-beta"] and s["writers"]["how"] == "cost" and word in s["writers"]["note"], "%s: the old rule still stops a runaway (%s)" % (word, s["writers"]["note"]))
        check(any("could not be measured" in m["Message"] for m in w["sns"].sent), "and the notice says so")
    w = writers_world(rows)
    s = gov.lambda_handler({"action": "tick"}, types.SimpleNamespace(get_remaining_time_in_millis=lambda: 350000))["storage"]
    check(s["held"] == ["justhodl-beta"] and s["writers"]["note"] == "no time left in this run", "no time to read the log: the old rule")
    w = writers_world(rows)
    m = sw.measure(w["s3"], "justhodl-dashboard-live", "2026-10-19", "857687956942", "us-east-1", budget_s=10, clock=iter(range(0, 10 ** 6, 3)).__next__)
    check(not m["ok"] and "not read in time" in m["reason"], "a list cut short at once is no measurement (%s)" % m["reason"])
    secs = {"t": 0.0}

    def slow_clock():
        secs["t"] += 0.05
        return secs["t"]
    rows2 = rows + [(LAMBDA_ARN % "justhodl-beta", "REST.PUT.OBJECT", 3000, "sym/")]
    w["s3"].files = day_log(rows2, small=5000, per=20)
    m = sw.measure(w["s3"], "justhodl-dashboard-live", "2026-10-19", "857687956942", "us-east-1", budget_s=70, clock=slow_clock, rng=random.Random(3))
    check(m["ok"] and 4 <= m["parts"] < 16 and m["writers"][0]["writer"] == "justhodl-alpha", "a list cut short later still tells the writer from its whole parts (%s parts, %s %s)" % (m.get("parts"), m["reason"], [(x["writer"], x["files"]) for x in m["writers"]]))
    gov.now_utc = lambda: PINNED


def test_storage_warn_names_the_writer_and_holds_nothing():
    w = writers_world([(LAMBDA_ARN % "justhodl-alpha", "REST.PUT.OBJECT", 9000, "idx/")], objects=600000)
    s = gov.lambda_handler({"action": "tick"}, Context())["storage"]
    check(s["assessment"]["level"] == "warn" and not w["lambda"].puts and s["writers"]["names"] == ["justhodl-alpha"], "warn day: nothing held, the writer is named")
    check("justhodl-alpha" in json.dumps(event_doc(w, "-storage-growth.json")), "in the event too")
    r = gov.lambda_handler({"action": "storage_writers", "day": "2026-10-19"}, Context())
    check(r["names"] == ["justhodl-alpha"] and r["cost_rule"][0] == "justhodl-beta" and not w["lambda"].puts, "storage_writers: read-only answer beside the old rule's")
    r = gov.lambda_handler({"action": "storage_selftest"}, Context())
    check(r["ok"] and r["writers_log"] == "readable" and sw.reachable(FakeS3(), "x").startswith("AttributeError"), "storage_selftest proves the log can be read")
    gov.now_utc = lambda: PINNED


def test_storage_writer_choice_is_pure_logic():
    m = {"total_files": 100, "total_gb": 1000.0, "writers": [
        {"writer": "a", "kind": "role", "files": 60, "gb": 10.0, "writes": 60}, {"writer": "b", "kind": "role", "files": 25, "gb": 900.0, "writes": 25},
        {"writer": "c", "kind": "role", "files": 10, "gb": 5.0, "writes": 10}]}
    eng = {"a", "b", "c"}
    check(sw.choose(m, "files", eng, set(), set(), 1, .2)[0] == ["a"] and sw.choose(m, "gb", eng, set(), set(), 1, .2)[0] == ["b"], "a day of size is judged by size")
    check(sw.choose(m, "files", eng, set(), set(), 3, .2)[0] == ["a", "b"], "a second strike never holds an engine below the share")
    check(sw.choose(m, "files", eng, {"a"}, {"b"}, 1, .2)[0] == [], "exempt and already held are passed over")
    cfg = core.merged_cfg(None)
    check(sw.basis_of({"delta_objects": 600000, "delta_gb": 20, "delta_pct": 2}, cfg) == "files" and sw.basis_of({"delta_objects": 100000, "delta_gb": 700, "delta_pct": 60}, cfg) == "gb", "basis")
    check([cfg[k] for k in ("storage_warn_gb", "storage_warn_pct", "storage_objects_warn", "storage_trip_gb", "storage_trip_pct", "storage_objects_trip", "storage_hold_top")]
          == [150.0, 20.0, 500000.0, 500.0, 50.0, 2000000.0, 1.0], "the warn and trip lines are the ones of v1.5.0")


# ------------------------------------------------------------- v1.6.0 trigger cap --
def breach_doc(src="justhodl-beta", dst="justhodl-gamma", reason="loop", hold=None):
    return {"id": "breach#20261103#%s#%s#%s" % (src, dst, reason), "at": "2026-11-03T04:00:00+00:00", "source": src, "target": dst,
            "kind": "handoff", "reason": reason, "limit": 1, "observed": 2, "hold": hold if hold is not None else [src, dst],
            "lineage": {"id": "c1", "root": src, "hop": 1, "path": [src, dst], "self_hop": 0, "n": 1}, "function": src, "guard_version": "2.0.0"}


def test_trigger_breach_holds_the_named_engines_under_cap():
    w = world(FLEET)
    set_control(w)
    doc = breach_doc()
    w["dynamodb"].breach(doc["id"], doc)
    r = gov.lambda_handler({"action": "trigger_breach", "breach_id": doc["id"]}, Context())
    check(r["status"] == "applied" and set(r["held"]) == {"justhodl-beta", "justhodl-gamma"}, "both ends of the loop held: %s" % json.dumps(r))
    puts = sorted(w["lambda"].puts)
    check(puts == [("justhodl-beta", 0), ("justhodl-gamma", 0)], "reserved concurrency 0 on both (%s)" % puts)
    led = state_of(w)["ledger"]
    e = led["lambda:justhodl-gamma"]
    check(e["stage"] == "CAP" and e.get("operator_hold") and e.get("trigger_breach") == doc["id"] and e["before"] == {"reserved": 5},
          "ledger: stage CAP, operator hold, breach id, before value kept (%s)" % json.dumps(e))
    check(w["dynamodb"].items[doc["id"]]["status"]["S"] == "applied", "record marked applied")
    check(any(k.endswith("-trigger-breach.json") for k in w["s3"].objects), "trigger-breach event recorded")
    check(any("trigger cap" in m["Subject"] for m in w["sns"].sent), "e-mail sent")
    # idempotent
    r2 = gov.lambda_handler({"action": "trigger_breach", "breach_id": doc["id"]}, Context())
    check(r2["status"] == "already applied" and len(w["lambda"].puts) == 2, "a second call changes nothing")
    # nothing automatic releases it: a restore leaves CAP alone, release_cap lifts it
    gov.lambda_handler({"action": "restore", "include_fuse": True}, Context())
    check(w["lambda"].fns["justhodl-gamma"]["reserved"] == 0, "restore does not lift a trigger-cap hold")
    r3 = gov.lambda_handler({"action": "release_cap", "function": "justhodl-gamma", "confirm": "justhodl-gamma", "reason": "fixed"}, Context())
    check(r3["status"] == "restored" and w["lambda"].fns["justhodl-gamma"]["reserved"] == 5, "release_cap restores the exact previous value (%s)" % r3)


def test_trigger_breach_refuses_bad_or_missing_records_and_exempts_the_control_plane():
    w = world(FLEET)
    set_control(w)
    r = gov.lambda_handler({"action": "trigger_breach", "breach_id": "nonsense"}, Context())
    check("error" in r, "needs a breach# id")
    r = gov.lambda_handler({"action": "trigger_breach", "breach_id": "breach#20261103#a#b#loop"}, Context())
    check(r.get("error") == "no such breach record", "unknown record refused")
    doc = breach_doc(src="justhodl-spend-governor", dst="justhodl-alpha", hold=["justhodl-spend-governor", "justhodl-alpha"])
    w["dynamodb"].breach(doc["id"], doc)
    r = gov.lambda_handler({"action": "trigger_breach", "breach_id": doc["id"]}, Context())
    check(r["held"]["justhodl-spend-governor"] == "exempt (control plane)" and w["lambda"].puts == [("justhodl-alpha", 0)],
          "the governor itself is never held; the engine is (%s)" % json.dumps(r["held"]))


def test_tick_sweeps_pending_breaches():
    w = world(FLEET)
    set_control(w)
    doc = breach_doc(src="justhodl-alpha", dst="justhodl-beta", reason="max_hops", hold=["justhodl-alpha"])
    w["dynamodb"].breach(doc["id"], doc)
    done = breach_doc(src="justhodl-gamma", dst="justhodl-beta", reason="max_hops", hold=["justhodl-gamma"])
    w["dynamodb"].breach(done["id"], done, status="applied")
    out = gov.lambda_handler({"action": "tick"}, Context())
    tb = out.get("trigger_breaches") or {}
    check(tb.get("pending") == 1 and [a["breach_id"] for a in tb.get("applied", [])] == [doc["id"]], "the pending record is applied, the applied one left alone (%s)" % json.dumps(tb))
    check(("justhodl-alpha", 0) in w["lambda"].puts and ("justhodl-gamma", 0) not in w["lambda"].puts, "only the pending record's engine is held")
    check(w["dynamodb"].items[doc["id"]]["status"]["S"] == "applied", "swept record marked applied")


def test_trigger_breach_in_monitor_mode_records_but_holds_nothing():
    w = world(FLEET)
    set_control(w, mode="monitor")
    doc = breach_doc()
    w["dynamodb"].breach(doc["id"], doc)
    r = gov.lambda_handler({"action": "trigger_breach", "breach_id": doc["id"]}, Context())
    check(r["status"] == "monitored" and not w["lambda"].puts and w["dynamodb"].items[doc["id"]]["status"]["S"] == "monitored",
          "monitor mode: nothing held, record marked monitored (%s)" % json.dumps(r))


def test_one_dear_look_stays_off_until_released():
    w = world(FLEET, limit=400, actual=100, daily=8.0)
    set_control(w, thresholds={"budget_rollover_days": 0})
    try:
        with_looks([look(alpha=0.4), look(beta=45.0)] + [look()] * 9)
        ticks(w, "2026-10-10T00:07:00", 10)
        st = state_of(w)
        check(w["lambda"].fns["justhodl-beta"]["reserved"] == 0 and st["ledger"]["lambda:justhodl-beta"]["stage"] == "CAP", "$45 in one look: off, and not back after 6 hours")
        check("justhodl-alpha" not in {e["id"] for e in st["ledger"].values()}, "nobody else is touched")
    finally:
        gov.sl, gov.now_utc = sl, (lambda: PINNED)


# ------------------------------------------------------------- v1.9.0: whole months at a limit ($400, then $600), hour by hour --
class MonthCE(FakeCE):
    """The bill as AWS shows it: every dollar appears 18 hours after it was spent."""
    def __init__(self, sim):
        super().__init__()
        self.sim = sim

    def get_cost_and_usage(self, TimePeriod, Granularity, Metrics, GroupBy=None, **kw):
        r = super().get_cost_and_usage(TimePeriod, Granularity, Metrics, GroupBy, **kw)
        for item in r["ResultsByTime"]:
            item["Total"]["UnblendedCost"]["Amount"] = str(self.sim.billed_day(item["TimePeriod"]["Start"]))
            if GroupBy and GroupBy[0].get("Key") == "USAGE_TYPE":
                item["Groups"] = [{"Keys": ["TimedStorage-ByteHrs"], "Metrics": {"UnblendedCost": {"Amount": str(self.sim.fixed)}}}]
        return r


class Month:
    """engines: {name: USD a day of Lambda}; writes: {name: USD a day of bucket requests}; fixed: storage, downloads and small services a day, which
    nothing stops; late: a fee booked on the last day.  storm(t) -> {name: USD a DAY} on top."""
    LAG_H, ALARM_MS = 18, 10e6                              # justhodl-runaway-duration (ops 17245)

    def __init__(self, start, spent, engines, writes=None, fixed=4.24, usual=13.0, late=26.5, storm=None, limit=400):
        self.t0, self.spent, self.engines, self.writes = datetime.fromisoformat(start).replace(tzinfo=timezone.utc), spent, engines, writes or {}
        self.fixed, self.usual, self.late, self.storm = fixed, usual, late, storm or (lambda t: {})
        self.hours = []                                     # [(when, USD)]
        self.log = []
        names = {"justhodl-" + n: {} for n in set(engines) | set(self.writes) | {"spend-governor", "guardrail-notify"}}
        self.w = world(names, limit=limit, actual=spent)
        set_control(self.w, thresholds={"budget_rollover_days": 0, "support_month_usd": 29}, fuse_interval_h=1)
        self.w["ce"] = MonthCE(self)
        self.usd_h = 3600 * 0.5 * 0.0000166667              # what an hour of one 512 MB copy costs

    def billed_day(self, day):
        d = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
        if d < self.t0.replace(hour=0, minute=0):
            return self.usual if d.month != self.t0.month or self.t0.day == 1 else self.spent / (self.t0.day - 1 + self.t0.hour / 24.0)
        seen = sum(u for t, u in self.hours if t.date() == d.date() and t <= self.now - timedelta(hours=self.LAG_H))
        return seen + (self.spent / (self.t0.day - 1 + self.t0.hour / 24.0) * self.t0.hour / 24.0 if d.date() == self.t0.date() and self.t0.day > 1 else 0.0)

    def run(self):
        fns, cw = self.w["lambda"].fns, self.w["cloudwatch"]
        t = self.t0
        out = None
        while t.month == self.t0.month:
            self.now = t
            on = lambda n: fns["justhodl-" + n].get("reserved") != 0
            extra = self.storm(t)
            rate = {n: (self.engines.get(n, 0.0) + extra.get(n, 0.0)) for n in set(self.engines) | set(extra) if on(n)}
            puts = {n: u / 24.0 for n, u in self.writes.items() if on(n)}
            cw.timeline.append((t, {"justhodl-" + n: u / 24.0 / self.usd_h * 3600 * 1000 for n, u in rate.items() if u}))
            del cw.timeline[:-40]
            self.hours.append((t, sum(rate.values()) / 24.0 + sum(puts.values()) + self.fixed / 24.0))
            if sum(cw.timeline[-1][1].values()) / 12.0 > self.ALARM_MS:       # the alarm: three hot 5-minute points, then a notice
                gov.now_utc = lambda t=t: t + timedelta(minutes=20)
                gov.lambda_handler(alarm_record("justhodl-runaway-duration"), Context())
                off = {n: u for n, u in rate.items() if not on(n)}
                self.hours[-1] = (t, self.hours[-1][1] - sum(off.values()) / 24.0 * 40 / 60)
                cw.timeline.append((t + timedelta(minutes=20), {k: v for k, v in cw.timeline[-1][1].items() if k[9:] not in off}))
            t += timedelta(hours=1)
            self.now = t
            if t.month != self.t0.month:
                break
            total = self.spent + sum(u for _, u in self.hours)
            self.w["budgets"].actual = self.spent + sum(u for h, u in self.hours if h <= t - timedelta(hours=self.LAG_H))
            gov.sl = types.SimpleNamespace(measure=lambda *a, _p=dict(puts), **k: look(out_gb=0.3, **{n: u for n, u in _p.items()}), strikes=sl.strikes, USD_WRITE=sl.USD_WRITE, USD_ARCHIVE=sl.USD_ARCHIVE)
            gov.now_utc = lambda t=t: t + timedelta(minutes=7)
            out = gov.lambda_handler({"action": "tick"}, Context())
            self.log.append((t, round(total, 1), out["stage"], state_of(self.w).get("brake_step") or 0))
        self.off = sorted(n for n in self.engines if fns["justhodl-" + n].get("reserved") == 0)
        self.total = self.spent + sum(u for _, u in self.hours) + self.late
        gov.sl, gov.now_utc = sl, (lambda: PINNED)
        return self


NORMAL_ENGINES = {"imf-full": 0.5, "eia-bank": 0.4, "research-papers": 0.3, "labor-leading": 0.5, "consumer-pulse": 0.4, "chart-data": 0.3, "asset-picker": 0.4, "daily-report-v3": 0.3}
NORMAL_WRITES = {"bank-histories": 0.8, "labor-leading": 0.4, "chart-data": 0.8, "asset-picker": 1.0}


def quiet(fn):
    import contextlib
    import io
    with contextlib.redirect_stdout(io.StringIO()):
        return fn()


def test_month_december_at_the_present_pace_pauses_nothing():
    m = quiet(Month("2026-12-25T17:00:00", 275.8, NORMAL_ENGINES, NORMAL_WRITES).run)
    check(m.total < 400 and not m.off and {x[2] for x in m.log} == {"NORMAL"}, "the rest of December at today's pace: $%.0f with the support fee, nothing paused" % m.total)


def test_month_creep_pauses_background_first_and_charts_last():
    big = {n: u * 5.5 for n, u in NORMAL_ENGINES.items()}
    m = quiet(Month("2026-12-25T17:00:00", 275.8, big, NORMAL_WRITES).run)
    steps = [x[3] for x in m.log]
    check(m.total < 400, "every engine at 5.5 times its cost for the rest of the month: $%.0f, under $400" % m.total)
    check(steps == sorted(steps) and 1 in steps and "imf-full" in m.off, "paused in steps, background first (%s, off: %s)" % (sorted(set(steps)), m.off))
    check("chart-data" not in m.off or max(steps) == 3 or m.log[-1][2] == "FREEZE", "charts and picks only at the last step")


def test_month_storms_of_every_size_stay_under_400():
    def at(day, hour, name, usd_day, days=9.0):
        t1 = datetime(2026, 12, day, hour, tzinfo=timezone.utc)
        return lambda t: {name: usd_day} if t1 <= t < t1 + timedelta(days=days) else {}
    for what, storm in (("an engine burning $60 an hour", at(28, 3, "imf-full", 1440.0)), ("the symbol engine at its December 25 rate", at(26, 12, "chart-data", 119.0)),
                        ("a slow leak of $2.40 an hour", at(26, 0, "labor-leading", 57.6)), ("one of $15 a day that no fuse sees", at(26, 0, "consumer-pulse", 15.0)),
                        ("$60 an hour on the last day", at(31, 5, "eia-bank", 1440.0))):
        m = quiet(Month("2026-12-25T17:00:00", 275.8, NORMAL_ENGINES, NORMAL_WRITES, storm=storm).run)
        check(m.total < 400, "%s: the month ends at $%.0f (stage %s, off: %s)" % (what, m.total, m.log[-1][2], ", ".join(m.off) or "nothing"))


def test_month_january_from_the_first():
    m = quiet(Month("2027-01-01T00:00:00", 0.0, NORMAL_ENGINES, NORMAL_WRITES, late=29.0).run)
    check(m.total < 400 and not m.off, "January at a normal pace: $%.0f, nothing paused" % m.total)
    m = quiet(Month("2027-01-01T00:00:00", 0.0, {n: u * 4 for n, u in NORMAL_ENGINES.items()}, NORMAL_WRITES, late=29.0).run)
    check(m.total < 400 and any(x[3] == 1 for x in m.log), "January with every engine at four times its cost: $%.0f, %d of %d engines off at the end, stage %s" % (m.total, len(m.off), len(NORMAL_ENGINES), m.log[-1][2]))


def test_month_600_december_and_january():
    m = quiet(Month("2026-12-30T04:00:00", 321.4, {n: u * 3 for n, u in NORMAL_ENGINES.items()}, NORMAL_WRITES, limit=600).run)
    check(m.total < 400 and not m.off, "$600: December's last two days with every engine at three times its cost: $%.0f, nothing paused" % m.total)
    m = quiet(Month("2027-01-01T00:00:00", 0.0, {n: u * 2.5 for n, u in NORMAL_ENGINES.items()}, NORMAL_WRITES, late=29.0, limit=600).run)
    check(m.total < 600 and not m.off, "$600: January with every engine at two and a half times its cost: $%.0f, nothing paused" % m.total)
    m = quiet(Month("2027-01-01T00:00:00", 0.0, {n: u * 6 for n, u in NORMAL_ENGINES.items()}, NORMAL_WRITES, late=29.0, limit=600).run)
    steps = [x[3] for x in m.log]
    check(m.total < 600 and 1 in steps and steps == sorted(steps) and "imf-full" in m.off, "$600: January at six times: $%.0f, steps %s, off %s" % (m.total, sorted(set(steps)), ", ".join(m.off)))
    check("chart-data" not in m.off or max(steps) == 3 or m.log[-1][2] == "FREEZE", "$600: charts and picks only at the last step")


def test_month_600_storms():
    def at(day, hour, name, usd_day, days=31.0):
        t1 = datetime(2027, 1, day, hour, tzinfo=timezone.utc)
        return lambda t: {name: usd_day} if t1 <= t < t1 + timedelta(days=days) else {}
    base = {n: u * 2.5 for n, u in NORMAL_ENGINES.items()}
    for what, storm in (("an engine burning $60 an hour", at(12, 3, "imf-full", 1440.0)), ("a slow leak of $2.40 an hour", at(5, 0, "labor-leading", 57.6)),
                        ("one of $15 a day that no fuse sees", at(2, 0, "consumer-pulse", 15.0)), ("$60 an hour on the last day", at(31, 5, "eia-bank", 1440.0))):
        m = quiet(Month("2027-01-01T00:00:00", 0.0, base, NORMAL_WRITES, late=29.0, storm=storm, limit=600).run)
        check(m.total < 600, "$600: %s: the month ends at $%.0f (stage %s, off: %s)" % (what, m.total, m.log[-1][2], ", ".join(m.off) or "nothing"))


def test_raise_brings_back_what_the_lower_limit_paused():
    w = world(FLEET, limit=400, actual=100, daily=8.0)
    set_control(w)
    gov.lambda_handler({"action": "tick"}, Context())
    w["budgets"].actual = state_of(w)["last"]["thresholds"]["steps"][2] + 1.0
    gov.lambda_handler({"action": "tick"}, Context())
    before = state_of(w)
    held = [e["id"] for e in before["ledger"].values() if e["stage"] == "BRAKE"]
    w["budgets"].limit = 600
    gov.lambda_handler({"action": "tick"}, Context())
    after = state_of(w)
    check(held and before["stage"] == "BRAKE" and after["stage"] == "NORMAL" and not [e for e in after["ledger"].values() if e["stage"] in ("BRAKE", "FREEZE")],
          "raised from $400 to $600: %d held before, all back at the next look (%s to %s)" % (len(held), before["stage"], after["stage"]))


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                import traceback
                traceback.print_exc()
                FAILS.append("%s raised %r" % (name, e))
    print("\n%d failure(s)" % len(FAILS))
    sys.exit(1 if FAILS else 0)
