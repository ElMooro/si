"""justhodl-engine-registry -- tests (fake AWS clients, nothing is called).

1.1.0 (2026-12-03): build() was also run against the live account before its deploy, nothing written
(aws/ops/STAGED/ops_7203_freshness_monitor_rehearsal.py, section A: 390 Scheduler entries read, none failed).
"""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source" / "lambda_function.py"
ARN = "arn:aws:lambda:us-east-1:123456789012:function:%s"


class _Pager:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kw):
        return iter(self.pages)


def _load(functions, rules, targets, schedules, details, producers=None):
    calls = {"get_schedule": [], "put": []}

    class Lam:
        def get_paginator(self, name):
            return _Pager([{"Functions": [{"FunctionName": n, "Runtime": "python3.12", "MemorySize": 512, "Timeout": 60} for n in functions]}])

    class Evb:
        def get_paginator(self, name):
            return _Pager([{"Rules": rules}])

        def list_targets_by_rule(self, Rule):
            return {"Targets": [{"Arn": ARN % fn} for fn in targets.get(Rule, [])]}

    class Sch:
        def get_paginator(self, name):
            return _Pager([{"Schedules": schedules}])

        def get_schedule(self, Name, GroupName):
            calls["get_schedule"].append((Name, GroupName))
            if Name not in details:
                raise RuntimeError("AccessDeniedException")
            return details[Name]

    class S3:
        def get_object(self, Bucket, Key):
            if producers is None:
                raise RuntimeError("NoSuchKey")
            return {"Body": types.SimpleNamespace(read=lambda: json.dumps(producers).encode())}

        def put_object(self, **kw):
            calls["put"].append(kw)

    clients = {"lambda": Lam(), "events": Evb(), "scheduler": Sch(), "s3": S3()}
    fake = types.ModuleType("boto3")
    fake.client = lambda svc, *a, **k: clients[svc]
    sys.modules["boto3"] = fake
    bc = types.ModuleType("botocore")
    bcc = types.ModuleType("botocore.config")
    bcc.Config = lambda **kw: None
    bc.config = bcc
    sys.modules["botocore"] = bc
    sys.modules["botocore.config"] = bcc
    spec = importlib.util.spec_from_file_location("registry_under_test", SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, calls


def test_scheduler_entries_carry_their_expression_and_time_zone():
    mod, calls = _load(
        functions=["justhodl-a", "justhodl-b", "justhodl-c"],
        rules=[{"Name": "a-daily", "State": "ENABLED", "ScheduleExpression": "cron(5 7 * * ? *)"}, {"Name": "an-event-rule", "State": "ENABLED"}],
        targets={"a-daily": ["justhodl-a"]},
        schedules=[{"Name": "b-weekly", "GroupName": "default", "State": "ENABLED", "Target": {"Arn": ARN % "justhodl-b"}},
                   {"Name": "b-off", "GroupName": "research", "State": "DISABLED", "Target": {"Arn": ARN % "justhodl-b"}},
                   {"Name": "c-unreadable", "State": "ENABLED", "Target": {"Arn": ARN % "justhodl-c"}},
                   {"Name": "stranger", "State": "ENABLED", "Target": {"Arn": ARN % "not-in-the-inventory"}}],
        details={"b-weekly": {"ScheduleExpression": "cron(0 9 ? * SUN *)", "ScheduleExpressionTimezone": "America/New_York"},
                 "b-off": {"ScheduleExpression": "rate(1 day)"}},
        producers={"generated_at": "2026-12-03T00:00:00+00:00", "producers": {"data/b.json": {"writers": ["justhodl-b"], "readers": ["justhodl-a"]}}})
    doc = mod.build()
    eng = doc["engines"]
    assert doc["version"] == "1.1.0" and doc["n_engines"] == 3 and doc["n_scheduled"] == 3
    assert eng["justhodl-a"]["schedules"] == [{"kind": "events", "name": "a-daily", "state": "ENABLED", "expr": "cron(5 7 * * ? *)"}]
    b = {x["name"]: x for x in eng["justhodl-b"]["schedules"]}
    assert b["b-weekly"]["expr"] == "cron(0 9 ? * SUN *)" and b["b-weekly"]["tz"] == "America/New_York" and b["b-weekly"]["state"] == "ENABLED"
    assert b["b-off"]["expr"] == "rate(1 day)" and b["b-off"]["tz"] == "UTC" and b["b-off"]["state"] == "DISABLED"
    c = eng["justhodl-c"]["schedules"][0]
    assert c["expr"] is None and "tz" not in c and eng["justhodl-c"]["scheduled"] is True, "an unreadable entry keeps the engine listed"
    assert sorted(calls["get_schedule"]) == [("b-off", "research"), ("b-weekly", "default"), ("c-unreadable", "default")]
    assert eng["justhodl-b"]["outs"] == ["data/b.json"] and eng["justhodl-a"]["reads"] == ["data/b.json"]
    assert calls["put"] == [], "build() writes nothing"


def test_no_scheduler_entries_means_no_reads_and_the_handler_writes_one_document():
    mod, calls = _load(functions=["justhodl-a"], rules=[], targets={}, schedules=[], details={})
    assert mod.fill_scheduler_expressions({"justhodl-a": {"schedules": []}}) == {"read": 0, "failed": 0}
    out = mod.lambda_handler()
    assert out["ok"] is True and out["n_engines"] == 1 and calls["get_schedule"] == []
    assert [kw["Key"] for kw in calls["put"]] == ["data/engine-registry.json"]
    assert json.loads(calls["put"][0]["Body"])["engines"]["justhodl-a"]["scheduled"] is False


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for name, fn in tests:
        fn()
        print("ok", name)
    print("engine-registry tests passed: %d" % len(tests))
