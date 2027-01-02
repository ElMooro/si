"""The live flag follows the same rule as the event list."""
import importlib.util, sys, types
from pathlib import Path
for m in ("boto3",):
    sys.modules.setdefault(m, types.SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("rotradar", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def test_stock_ratio_needs_twelve_percent():
    s = [("d%03d" % i, 100.0) for i in range(300)] + [("e%02d" % i, 90 + i * 0.78) for i in range(21)]
    assert L.thrust_events(s, thrust_pct=12.0)
    assert L.live_state(s, 12.0)["thrust_live"] is True and L.live_state(s)["thrust_live"] is False


def test_middle_of_two_is_their_mean():
    assert L.stats([-14.7, -0.2])["median_pct"] == -7.4 or L.stats([-14.7, -0.2])["median_pct"] == -7.5
