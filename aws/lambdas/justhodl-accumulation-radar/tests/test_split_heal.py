"""heal_splits: real buffer cases of 2026-12-23 (data/_cycle/pv.json)."""
import ast, math, pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def load():
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    keep = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == "heal_splits") or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "COMMON_RATIOS")]
    ns = {"math": math}
    exec(compile(ast.Module(body=keep, type_ignores=[]), str(SRC), "exec"), ns)
    return ns["heal_splits"]


def rec(c, v):
    return {"d": ["2026-11-%02d" % (i + 1) for i in range(len(c))], "c": list(c), "v": list(v), "m": [10.0] * len(c)}


def test_a_split_is_adjusted_once():
    heal, r = load(), rec([800, 790, 810, 805, 797.2, 83.6, 85, 84, 86, 85], [10, 11, 9, 10, 10, 85, 80, 90, 82, 84])
    ev = heal(r)
    assert [e["factor"] for e in ev] == [0.1] and abs(r["c"][0] - 80.0) < 1e-6 and r["v"][0] == 100 and r["m"][0] == 100.0
    assert heal(r) == []


def test_a_crash_stays_a_crash():
    c, v = [50, 51, 50, 49, 50, 24, 23, 24, 22, 23], [10, 11, 9, 10, 10, 140, 90, 60, 50, 40]
    r = rec(c, v)
    assert load()(r) == [] and r["c"] == c


if __name__ == "__main__":
    test_a_split_is_adjusted_once(); test_a_crash_stays_a_crash(); print("ok")
