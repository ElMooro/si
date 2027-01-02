"""Preferred issues carry no buyback yield of the common stock, and a count is not the length of a cut list."""
import ast
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
ns = {}
exec(compile(ast.Module([n for n in ast.parse(SRC).body if getattr(n, "name", "") == "preferred_share"], []), "fc", "exec"), ns)


def test_preferred_and_counts():
    names = ("FCNCO", "FCNCP", "FCNCA", "CMCSA", "GOOGL", "TRIP", "BRK-B", None)
    assert [t for t in names if ns["preferred_share"](t)] == ["FCNCO", "FCNCP"]
    assert "n_posture[p] = every[:25], len(every)" in SRC
