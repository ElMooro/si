"""One result per call here, every check beside it; no network, no AWS."""
import importlib.util
import io
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "shared"))


def load(name, items=(), objects=None):
    class S3:
        def __init__(self): self.objects = dict(objects or {})
        def get_object(self, Bucket, Key): return {"Body": io.BytesIO(self.objects[Key])}
        def put_object(self, Bucket, Key, Body, **kw): self.objects[Key] = Body
    s3 = S3()
    boto = types.ModuleType("boto3")
    boto.client = lambda *a, **k: s3
    boto.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: types.SimpleNamespace(scan=lambda **kw: {"Items": list(items)}))
    sys.modules["boto3"] = boto
    secret = types.ModuleType("managed_secret"); secret.managed_secret = lambda *a, **k: ""
    sys.modules["managed_secret"] = secret
    spec = importlib.util.spec_from_file_location(name, HERE.parent / "source/lambda_function.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m, s3


def test_the_counted_check_is_the_calls_horizon_or_the_longest_one():
    m, _ = load("lb")
    oc = {"day_%d" % d: {"correct": d == 30, "return_pct": d} for d in (7, 14, 30)}
    call = {"predicted_direction": "UP", "outcomes": oc}
    assert m.outcome(call) == (True, 30.0)                                   # not day_7, the last one as text
    assert m.outcome(dict(call, horizon_days_primary=14)) == (False, 14.0)
    assert m.counted_window({"outcomes": {"day_90": {}, "day_180": {}}}) == "day_180"


def test_board_gives_both_counts_and_the_dates():
    items = [{"signal_type": "eng:x", "predicted_direction": "UP", "logged_at": "2026-04-0%dT01:00:00" % (1 + i % 3),
              "outcomes": {"day_7": {"correct": False, "return_pct": -1}, "day_30": {"correct": True, "return_pct": 5}}} for i in range(6)]
    g = types.ModuleType("graded_signals"); g.wrap = lambda t: t
    sys.modules["graded_signals"] = g
    m, s3 = load("lb", items); m.lambda_handler()
    r = json.loads(s3.objects["data/engine-leaderboard.json"])["board"][0]
    assert (r["win_pct"], r["n"], r["every_check_win_pct"], r["every_check_n"]) == (100.0, 6, 50.0, 12), r
    assert r["checked_after_days"] == {"30": 6} and (r["first_call"], r["last_call"], r["n_call_days"]) == ("2026-04-01", "2026-04-03", 3)


def test_a_dealer_engine_is_not_the_deal_scanner():
    m, _ = load("lb")
    assert "deal-scanner" not in m.link_for("dealer_duration_twist") and m.link_for("deal-scanner").endswith("/deal-scanner.html")
    assert m.link_for("squeeze_risk").endswith("/short-interest.html") and m.link_for("ml_risk").endswith("/risk-gate.html")


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f(); print("ok", n)
