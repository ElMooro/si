"""Bull and bear events of an average are the same events as all of them, sorted."""
import ast
import math
from pathlib import Path
from statistics import median

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
ns = {"median": median}
exec(compile(ast.Module([n for n in ast.parse(SRC).body if getattr(n, "name", "") in ("mas_of", "study_index") or
     (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "MAS")], []), "ma", "exec"), ns)


def test_regimes_add_up():
    closes = [100 + 25 * math.sin(i / 170) + 6 * math.sin(i / 23) + 2 * math.sin(i / 5) for i in range(3000)]
    out = ns["study_index"](["d%d" % i for i in range(3000)], closes, "x")
    seen = 0
    for m in ns["MAS"]:
        for kind in ("touch_n", "breakdown_n", "reclaim_n"):
            n = {r: out["events"]["ma%d_%s" % (m, r)][kind] for r in ("bull", "bear", "all")}
            assert n["bull"] + n["bear"] == n["all"], (m, kind, n)
            seen += n["all"]
    assert seen > 20


def test_the_label_states_the_first_year_on_file():
    assert "1971+ SPX base and QQQ" not in SRC and '"SPX (%s+)" % sp[0][0][:4]' in SRC
