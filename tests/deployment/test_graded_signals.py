"""Engines that learn from past calls read the checked grades, never the ones the old grader left on the tables."""
import gzip
import json
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import graded_signals as GS  # noqa: E402

IDX = {f: i for i, f in enumerate(["signal_id", "window_key", "status", "correct", "return_pct", "excess_pct", "entry_raw",
                                   "entry_factor", "exit_raw", "exit_t"])}
ROWS = [["a", "day_14", "graded", True, 1.2, -0.9, 63.56, 1.0, 64.32, 1785787200000],
        ["a", "day_30", "graded", False, -5.0, -7.0, 63.56, 1.0, 60.38, 1786996800000],
        ["b", "day_14", "unscoreable", None, None, None, 1.0, 1.0, 1.0, 0],
        ["c", "day_7", "graded", True, -3.0, -4.0, 10.0, None, 9.7, 1785787200000]]
GRADES = json.loads(gzip.decompress(GS.encode(ROWS, IDX, "now")))


class Table:
    def __init__(self, name, items):
        self.name, self.items, self.kw = name, items, None

    def scan(self, **kw):
        self.kw = kw
        return {"Items": [dict(i) for i in self.items], "LastEvaluatedKey": {"k": 1}}


def test_file_holds_only_checked_grades():
    assert GRADES["n_signals"] == 2 and set(GRADES["grades"]) == {"a", "c"}


def test_signals_lose_old_results_and_get_the_checked_ones():
    t = Table(GS.SIGNALS, [{"signal_id": "a", "predicted_direction": "UP", "outcomes": {"day_7": {"return_pct": Decimal("125977")}}},
                           {"signal_id": "z", "predicted_direction": "UP", "outcomes": {"day_7": {"return_pct": Decimal("5")}}},
                           {"signal_id": "c", "predicted_direction": "UNDERPERFORM", "outcomes": {}}])
    r = GS._Table(t, GRADES["grades"]).scan(ProjectionExpression="outcomes")
    a, z, c = r["Items"]
    assert set(a["outcomes"]) == {"day_14", "day_30"} and float(a["outcomes"]["day_14"]["return_pct"]) == 1.2
    assert z["outcomes"] == {}                                  # no checked grade: nothing, not the old figure
    assert float(c["outcomes"]["day_7"]["excess_return"]) == -4.0 and "return_pct" not in c["outcomes"]["day_7"]
    assert "signal_id" in t.kw["ProjectionExpression"] and r["LastEvaluatedKey"] == {"k": 1}


def test_outcome_rows_without_a_checked_grade_are_left_out():
    t = Table(GS.OUTCOMES, [{"outcome_id": "a_day_14", "predicted_dir": "UP", "correct": False, "checked_at": "2026-12-01",
                             "outcome": {"ticker": "EEM", "return_pct": Decimal("99999")}},
                            {"outcome_id": "b_day_14", "predicted_dir": "UP", "correct": True, "outcome": {}}])
    rows = GS._Table(t, GRADES["grades"]).scan()["Items"]
    assert len(rows) == 1 and rows[0]["correct"] is True and rows[0]["outcome"]["ticker"] == "EEM"
    assert rows[0]["checked_at"].startswith("2026-08-03") and float(rows[0]["outcome"]["price_at_check"]) == 64.32


def test_no_engine_reads_raw_results_again():
    allowed = {"justhodl-outcome-checker", "justhodl-calibrator", "justhodl-signal-scorecard",      # read the ledger itself
               "justhodl-regime-anomaly", "justhodl-calibration-snapshotter", "justhodl-health-monitor",   # count rows only
               "justhodl-morning-intelligence", "justhodl-ab-test", "justhodl-calibration-snapshot"}
    bad = []
    for p in (ROOT / "aws" / "lambdas").glob("*/source/lambda_function.py"):
        s = p.read_text(errors="ignore")
        if "justhodl-outcomes" in s and "graded_signals" not in s and p.parts[-3] not in allowed:
            bad.append(p.parts[-3])
    assert bad == []
