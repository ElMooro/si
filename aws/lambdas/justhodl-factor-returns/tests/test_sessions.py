"""A market holiday is not a second copy of the day before."""
import ast
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "aws/shared"))
from factory_core import session  # noqa: E402

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
ns = {"session": session, "date": date, "timedelta": timedelta}
exec(compile(ast.Module([n for n in ast.parse(SRC).body if getattr(n, "name", "") in ("last_session", "sessions_only")], []), "fr", "exec"), ns)


def test_sessions():
    kept = ns["sessions_only"]({"2026-07-02": {"LOWVOL": 4.649}, "2026-07-03": {"LOWVOL": 5.108}, "2026-09-07": {}, "2026-11-26": {}, "2026-11-27": {}})
    assert sorted(kept) == ["2026-07-02", "2026-11-27"]
    assert ns["last_session"](date(2026, 7, 3)) == "2026-07-02" and ns["last_session"](date(2026, 12, 22)) == "2026-12-22"
    assert ns["last_session"](date(2026, 12, 27)) == "2026-12-24"
