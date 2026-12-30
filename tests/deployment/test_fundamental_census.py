"""The census reads the fundamental-graphs cache under that engine's current version (Dec 30 2026: it read v21 while v25 was written)."""
import re
from pathlib import Path

R = Path(__file__).resolve().parents[2]


def ver(path, name):
    m = re.search(r'^%s\s*=\s*"(v\d+)"' % name, (R / path).read_text(), re.M)
    assert m, (path, name)
    return m.group(1)


def test_census_reads_the_current_fundamental_graphs_cache():
    fg = ver("aws/lambdas/justhodl-fundamental-graphs/source/lambda_function.py", "CACHE_VER")
    ce = ver("aws/lambdas/justhodl-fundamental-census/source/lambda_function.py", "FG_CACHE_VER")
    assert fg == ce, "census reads %s, fundamental-graphs writes %s" % (ce, fg)
    src = (R / "aws/lambdas/justhodl-fundamental-census/source/lambda_function.py").read_text()
    assert '_quarter_" + FG_CACHE_VER' in src and "_quarter_v21" not in src.split("FG_CACHE_VER =")[1]
