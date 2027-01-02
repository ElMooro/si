import os, sys, pathlib
from datetime import date, timedelta
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
R = pathlib.Path(__file__).resolve().parents[4]
sys.path[:0] = [str(R / "aws/lambdas/justhodl-cot-tracker/source"), str(R / "aws/shared")]
import lambda_function as L


def recs(n):
    d = date(2026, 12, 15)
    return [{"date": (d - timedelta(days=7 * i)).isoformat(), "openInterestAll": 1000,
             "noncommPositionsLongAll": 500 + (i % 7) * 10 + (0 if i < 29 else -300), "noncommPositionsShortAll": 100} for i in range(n)]


def test_three_year_score_is_not_the_half_year_score():
    c = L.process_contract("ES", "S&P", "X", recs(156))
    assert c["n_weeks"] == 29 and c["n_weeks_3y"] == 156 and len(c["history"]) == 26
    assert c["z_score"] != c["z_score_3y"] and c["z_score_3y"] > 1 and c["z_score"] < 0


def test_few_reports_give_no_score():
    c = L.process_contract("ZO", "Oats", "X", recs(4))
    assert c["z_score"] is None and c["z_score_3y"] is None and c["extreme_signal"] is None
    assert L.process_contract("ZO", "Oats", "X", recs(40))["z_score_3y"] is None
