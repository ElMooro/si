"""Averages divide by the days the articles cover, not by the days that were asked for."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC.parents[2] / "shared")]
sys.modules.setdefault("managed_secret", types.SimpleNamespace(managed_secret=lambda *a, **k: "x"))
spec = importlib.util.spec_from_file_location("narrative", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)
NOW = 1798023600.0  # 2026-12-23 11:00 UTC


def test_capped_list_covers_eleven_days():
    art = [{"published_utc": "2026-12-12T11:00:00Z"}, {"published_utc": "2026-12-23T09:00:00Z"}]
    assert round(L.window_days(art, NOW, False), 1) == 11.0
    assert L.window_days(art, NOW, True) == 30.0
    assert L.window_days([{}], NOW, False) is None


def test_month_ratio_needs_two_weeks():
    p = L.paces(15, 37, 51, 11.0, NOW)
    assert round(p["avg30"], 2) == 4.64 and p["month"] is None
    assert round(p["today"], 2) == round(15 / (1 + 11 / 24) / (22 / 6), 2)
    steady = L.paces(10, 52, 210, 30.0, NOW)
    assert 0.9 < steady["month"] < 1.1
