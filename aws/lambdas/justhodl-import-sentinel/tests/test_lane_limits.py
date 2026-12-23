"""A lane that is slow by design is not called dead; every other lane keeps the two-day limit."""
import ast
from pathlib import Path
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SRC.read_text()); env = {}
exec(compile(ast.Module(body=[n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == "lane_limit")
     or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("DEAD_LANE_H", "LANE_MAX_H"))], type_ignores=[]), str(SRC), "exec"), env)


def test_limits():
    f = env["lane_limit"]
    assert f("fund-owners") > 549 and 56 < f("imf-full") < 24 * 10 and f("institutions") > 69
    assert f("eurostat") == 48
