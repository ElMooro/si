"""A call that was never judged is neither right nor wrong (2026-12-23: 176 of 319 signals read too low)."""
import importlib.util, os, sys, time
from datetime import datetime, timedelta, timezone
HERE = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]


def test_only_judged_calls_count(monkeypatch):
    spec = importlib.util.spec_from_file_location("halflife", os.path.join(HERE, "..", "source", "lambda_function.py"))
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    now = datetime.now(timezone.utc).isoformat()
    row = lambda **k: {"signal_type": {"S": "a"}, "window_key": {"S": "day_7"}, "logged_at": {"S": now}, **k}
    items = [row(correct={"BOOL": True}), row(correct={"BOOL": True}), row(correct={"BOOL": False}), row(), row(correct={"NULL": True})]

    class Table:
        def scan(self, **k):
            return {"Items": items}

    monkeypatch.setitem(sys.modules, "graded_signals", type(sys)("graded_signals"))
    sys.modules["graded_signals"].wrap_client = lambda c: Table()
    stats, read, pages, complete, unjudged = m._scan_segment(0, 1, datetime.now(timezone.utc) - timedelta(days=90), time.time() + 30)
    assert (read, unjudged, complete) == (5, 2, True)
    assert stats[("a", "day_7")][:2] == [3, 2]
    monkeypatch.setattr(m, "SCAN_SEGMENTS", 1)
    assert m.scan_outcome_stats()[1]["not_judged"] == 2
