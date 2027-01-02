"""The two 13F engines ask the same filer number for a fund, and the number is the one that files today."""
import ast
from pathlib import Path

LAMBDAS = Path(__file__).resolve().parents[2]


def watchlist(engine):
    tree = ast.parse((LAMBDAS / engine / "source/lambda_function.py").read_text(encoding="utf-8"))
    return next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign) and n.targets[0].id == "WATCHLIST")


def test_same_roster_and_current_numbers():
    a, b = watchlist("justhodl-sec-13f"), watchlist("justhodl-13f-positions")
    assert a == b and len(set(a.values())) == 18
    assert a["PERSHING"] == "0002026053" and a["GREENLIGHT"] == "0001489933" and a["ELLIOTT"] == "0001791786"
