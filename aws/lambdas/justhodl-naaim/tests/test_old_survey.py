"""A survey that stopped gives no verdict."""
import ast
from datetime import date, datetime
from pathlib import Path
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SRC.read_text()); env = {"datetime": datetime}
exec(compile(ast.Module(body=[n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == "verdict")
     or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "MAX_SURVEY_AGE_DAYS")], type_ignores=[]), str(SRC), "exec"), env)
v = env["verdict"]


def test_verdicts():
    assert v(79.7, .35, "2026-07-29", date(2026, 12, 18)) == (None, "NO_READING", 142)
    assert v(79.7, .35, "2026-12-16", date(2026, 12, 18)) == (0, "NEUTRAL", 2)
    assert v(20, -1, "2026-12-16", date(2026, 12, 18))[:2] == (2, "WASHED_OUT")
    assert v(110, 1, "2026-12-16", date(2026, 12, 18))[:2] == (-2, "LEVERED_EUPHORIA")
    assert v(97, 1, "2026-12-16", date(2026, 12, 18))[:2] == (-1, "EUPHORIC") and v(38, 0, "2026-12-16", date(2026, 12, 18))[0] == 1
