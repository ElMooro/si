"""A reading is a week, so the day of the week cannot move it."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("gtrends", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)
L.TERM_PAUSE_S = 0


class Session:
    def __init__(self, v): self.v = v
    def timeline(self, term): return [("2026-12-%02d" % (i + 1), x) for i, x in enumerate(self.v)], None


def test_weekend_dip_does_not_move_the_level():
    week = [50, 50, 50, 50, 50, 15, 15]
    for cut in (0, 3, 6):
        r = L.fetch_index_data(Session((week * 4)[:28 - cut]), "x", ["a"])
        assert r["current"] == 40.0 and r["delta_pp"] == 0.0 and r["regime"] == "WATCHING"


def test_short_series_is_no_reading():
    assert L.fetch_index_data(Session([50] * 13), "x", ["a"])["current"] is None
