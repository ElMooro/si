import ast
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source" / "lambda_function.py").read_text()


def test_note_follows_the_reading():
    fn = next(n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "novelty_note")
    ns = {}
    exec(ast.unparse(fn), ns)
    assert "85.8%" in ns["novelty_note"](85.8) and "size down" not in ns["novelty_note"](85.8)
    assert "size down" in ns["novelty_note"](98.0)
    assert '"note": novelty_note(pct)' in SRC
