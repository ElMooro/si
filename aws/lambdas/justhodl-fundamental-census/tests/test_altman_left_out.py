"""No network, no AWS."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def test_a_bank_and_an_impossible_figure_have_no_altman_score():
    ns = {}
    exec(compile(ast.Module(body=[n for n in ast.parse(SRC.read_text(encoding="utf-8")).body if isinstance(n, ast.FunctionDef) and n.name == "without_false_altman"], type_ignores=[]), "x", "exec"), ns)
    f = ns["without_false_altman"]
    assert f({"altman_z": -0.2, "pb": 1.1}, "Financial Services") == {"altman_z": None, "pb": 1.1}
    assert f({"altman_z": 4663785.6}, "Healthcare")["altman_z"] is None and f({"altman_z": -12754.8}, "Real Estate")["altman_z"] is None
    assert f({"altman_z": 139.1, "altman_z_prime": 5.0}, "Technology") == {"altman_z": 139.1, "altman_z_prime": 5.0}
