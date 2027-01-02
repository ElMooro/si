"""House filings are ordered by the real filing date, not by its month/day/year text (2026-12-23)."""
import ast
import pathlib
from datetime import datetime

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def load():
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    ns = {"datetime": datetime}
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "filing_day"], type_ignores=[]), str(SRC), "exec"), ns)
    return ns["filing_day"]


def test_newest_first_and_unreadable_dates_last():
    day = load()
    dates = ["9/9/2026", "12/1/2026", "", "10/15/2026", "1/2/2026", None, "12/11/2026"]
    assert sorted(dates, key=day, reverse=True) == ["12/11/2026", "12/1/2026", "10/15/2026", "9/9/2026", "1/2/2026", "", None]


def test_the_house_list_is_sorted_with_it():
    assert "filings.sort(key=lambda x: filing_day(" in SRC.read_text(encoding="utf-8")


if __name__ == "__main__":
    test_newest_first_and_unreadable_dates_last(); test_the_house_list_is_sorted_with_it(); print("ok")
