"""TVC:XX03Y is a 3-year government yield: it must never fall back to a 3-month rate (1.10.3)."""
import ast
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source" / "lambda_function.py").read_text()


def _fn():
    tree = ast.parse(SRC)
    keep = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "tv_equivalents":
            keep.append(node)
        elif isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ("_TENOR", "_ISO3", "ECON_EQUIV", "UST_TENORS") for t in node.targets):
            keep.append(node)
    ns = {"re": re}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "tv_eq", "exec"), ns)
    return ns["tv_equivalents"]


def test_three_year_has_no_three_month_rate():
    f = _fn()
    for sym in ("TVC:HK03Y", "TVC:CH03Y", "TVC:GB03Y", "TVC:DE03Y"):
        assert not any("IR3TIB01" in pid for pid, _ in f(sym)), sym


def test_three_month_bill_keeps_interbank_fallback():
    f = _fn()
    assert any(pid == "fred:IR3TIB01GBM156N" for pid, _ in f("TVC:GB03MY"))


def test_ten_year_keeps_oecd_long_rate():
    f = _fn()
    assert any(pid == "fred:IRLTLT01ITM156N" for pid, _ in f("TVC:IT10Y"))
