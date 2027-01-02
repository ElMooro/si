"""Days in a regime are counted from the kept readings."""
import ast
from datetime import datetime, timezone
from pathlib import Path
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SRC.read_text()); env = {"datetime": datetime}
exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "time_in_regime"], type_ignores=[]), str(SRC), "exec"), env)
f = env["time_in_regime"]; NOW = datetime(2026, 12, 23, 18, tzinfo=timezone.utc)


def test_run():
    rows = [{"as_of": "2026-12-%02dT18:00:00+00:00" % d, "regime": "RISK_OFF" if d < 20 else "NEUTRAL"} for d in range(10, 23)]
    assert f(rows, "NEUTRAL", NOW) == (3.0, "2026-12-20T18:00:00+00:00")
    assert f(rows, "RISK_ON", NOW)[0] == 0 and f([], "NEUTRAL", NOW)[0] == 0
