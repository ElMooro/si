"""Sales growth is measured against the same fiscal quarter a year earlier, never the quarter before."""
import ast
from datetime import datetime
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
NODE = next(n for n in ast.parse(SOURCE.read_text()).body if isinstance(n, ast.FunctionDef) and n.name == "year_growth")
SCOPE = {"datetime": datetime}
exec(compile(ast.Module(body=[NODE], type_ignores=[]), "<year_growth>", "exec"), SCOPE)
year_growth = SCOPE["year_growth"]


def rows():
    """A business whose Christmas quarter is twice the others: +10% a year now, +5% a quarter earlier."""
    return [{"date": d, "fiscalYear": y, "period": p, "revenue": v} for d, y, p, v in (
        ("2026-12-26", "2026", "Q4", 220), ("2026-09-26", "2026", "Q3", 105), ("2026-06-27", "2026", "Q2", 100),
        ("2026-03-28", "2026", "Q1", 100), ("2025-12-27", "2025", "Q4", 200), ("2025-09-27", "2025", "Q3", 100))]


def test_growth_is_on_the_year_whatever_the_season_or_the_order():
    now, before, end = year_growth(rows())
    assert (round(now, 6), round(before, 6), end) == (0.1, 0.05, "2026-12-26")
    assert year_growth(list(reversed(rows())))[0] == now


def test_no_quarter_a_year_earlier_is_unknown_not_a_quarterly_figure():
    short = rows()[:4]
    assert year_growth(short) == (None, None, "2026-12-26")
    gap = [r for r in rows() if r["date"] != "2025-12-27"]
    assert year_growth(gap)[0] is None and round(year_growth(gap)[1], 6) == 0.05
    for change in ({"revenue": 0}, {"revenue": None}, {"date": "2025-06-27"}):
        bad = rows()
        bad[4] = {**bad[4], **change}
        assert year_growth(bad)[0] is None, change
    assert year_growth(None) == (None, None, None) and year_growth([]) == (None, None, None)


def test_the_engine_reads_statements_with_one_request():
    source = SOURCE.read_text()
    body = source[source.index("def fetch_ticker("):source.index("def zify(")]
    assert body.count("fmp(") == 4 and body.count('fmp("income-statement", {') == 1 and "income-statement-growth" not in source


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("year growth tests passed")
