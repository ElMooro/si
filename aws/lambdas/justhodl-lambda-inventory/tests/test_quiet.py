"""Only an engine that had a start and stayed silent is dead."""
import ast
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SRC.read_text())
env = {"re": re, "timedelta": timedelta}
exec(compile(ast.Module(body=[n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name in ("_field", "due_since", "quiet_kind"))
     or (isinstance(n, ast.Assign) and n.targets[0].id in ("DAYS", "MONTHS"))], type_ignores=[]), str(SRC), "exec"), env)
NOW = datetime(2026, 12, 23, 6, 3, tzinfo=timezone.utc)          # a Wednesday
SINCE = NOW - timedelta(hours=26)


def kind(*rules):
    return env["quiet_kind"]([{"schedule": s, "state": st} for s, st in rules], SINCE, NOW)


def test_live_cases_of_december_23():
    assert kind(("cron(11 23 * * ? *)", "DISABLED")) == "switched_off"
    assert kind(("cron(0 5 ? * SUN *)", "ENABLED")) == "not_due"
    assert kind(("cron(0 11 ? * MON *)", "ENABLED"), ("cron(0 12 * * ? *)", "DISABLED")) == "not_due"
    assert kind(("cron(0 9 1 * ? *)", "ENABLED")) == "not_due"
    assert kind(("rate(7 days)", "ENABLED")) == "not_due"
    assert kind(("cron(0 13 ? * MON-FRI *)", "ENABLED")) == "dead"       # Tuesday 13:00 passed in silence
    assert kind(("rate(1 hour)", "ENABLED")) == "dead"
    assert kind(("cron(0/15 * * * ? *)", "ENABLED")) == "dead"


def test_an_unreadable_schedule_is_never_an_excuse():
    assert kind(("cron(0 13 L * ? *)", "ENABLED")) == "dead"
    assert kind((None, "ENABLED")) == "dead"
