"""An engine that runs once a day is healthy after one run; limits wider than a day are left alone."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import expectations as E


def test_one_run_a_day_is_enough():
    assert all((v.get("min_invocations_24h") or 0) <= 1 for v in E.EXPECTATIONS.values())
    assert E.EXPECTATIONS["lambda:justhodl-outcome-checker"]["min_invocations_24h"] == 0


def test_a_daily_file_is_green_for_fifty_hours_then_yellow_then_red():
    s = E.EXPECTATIONS["s3:crypto-intel.json"]
    state = lambda h: E.status_for_age(h * 3600, s["fresh_max"], s["warn_max"])
    assert [state(h) for h in (24, 49, 60, 80)] == ["green", "green", "yellow", "red"]


def test_wider_limits_and_unjudged_files_stay():
    assert E.EXPECTATIONS["s3:data/dealer-survey.json"]["fresh_max"] == 700000
    assert E.EXPECTATIONS["s3:data.json"]["fresh_max"] is None
