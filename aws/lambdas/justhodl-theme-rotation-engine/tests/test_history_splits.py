"""A fund that split inside the 120 days is measured on one share count (2026-12-23: SOXX, MTUM, QUAL and ITA showed 60-day falls of 64 to 79%)."""
from contextlib import redirect_stdout
from datetime import date, timedelta
from pathlib import Path
import io
import sys

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "tests"), str(ROOT / "aws/shared")]
from test_engine_output_ownership import Store, load


def test_a_split_inside_the_window_leaves_the_return_true():
    g = load("theme-rotation-engine", Store())["lambda_handler"].__globals__
    start = date(2026, 7, 1)
    true = [100.0 + i * 0.1 for i in range(120)]
    rows = [{"date": (start + timedelta(days=i)).isoformat(), "close": c * (3 if i < 85 else 1), "volume": 1000.0 / (3 if i < 85 else 1)} for i, c in enumerate(true)]
    g["_http_get_json"] = lambda url, timeout=15: rows[::-1]
    with redirect_stdout(io.StringIO()) as said:
        h = g["fetch_history"]("SOXX")
    assert all(abs(x["close"] - c) < 0.001 and abs(x["volume"] - 1000) < 1e-6 for x, c in zip(h, true)) and "[split-heal] SOXX" in said.getvalue()
    m = g["compute_theme_metrics"]("SOXX", "Semis", "AI_SEMI", h, h)
    assert m["ret_60d"] > 0 and m["rs_60d"] == 0 and m["above_ma100"] and abs(m["vol_ratio_20v60"] - 1) < 0.01


if __name__ == "__main__":
    test_a_split_inside_the_window_leaves_the_return_true(); print("ok")
