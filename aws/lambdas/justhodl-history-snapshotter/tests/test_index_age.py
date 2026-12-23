"""The index is rebuilt by age, not only by the minute the engine happens to run at."""
import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SRC.read_text())


def age(head):
    class S3:
        head_object = staticmethod(head)
    env = {"s3": S3, "S3_BUCKET": "b", "datetime": datetime, "timezone": timezone}
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_index_age_h"], type_ignores=[]), str(SRC), "exec"), env)
    return env["_index_age_h"]()


def test_age():
    assert 23 < age(lambda **k: {"LastModified": datetime.now(timezone.utc) - timedelta(hours=24)}) < 25
    assert age(lambda **k: {"LastModified": datetime.now(timezone.utc)}) < 1
    def missing(**k): raise KeyError("404")
    assert age(missing) >= 20


def test_the_daily_run_rebuilds():
    assert "minute < 5 or _index_age_h() >= 20" in SRC.read_text()
