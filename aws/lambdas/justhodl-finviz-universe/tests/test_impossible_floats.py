"""No network, no AWS."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def test_more_than_every_free_share_sold_short_is_no_figure():
    ns = {}
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "blank_impossible_floats"], type_ignores=[]), "x", "exec"), ns)
    u = ns["blank_impossible_floats"]({"RUM": {"short_float_pct": 286.0, "float_shares": 4.0}, "A": {"short_float_pct": 1.6, "float_shares": 280.0}, "B": {"short_float_pct": None}})
    assert u["RUM"]["short_float_pct"] is None and u["RUM"]["float_shares"] is None and u["RUM"]["short_float_rejected_pct"] == 286.0
    assert u["A"] == {"short_float_pct": 1.6, "float_shares": 280.0}
