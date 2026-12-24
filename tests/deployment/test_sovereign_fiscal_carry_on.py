"""Foreign Treasury holdings carry on past the Treasury's yearly history file, only where both sources agree."""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path.insert(0, str(ROOT / "aws/shared"))


def load():
    p = ROOT / "aws/lambdas/justhodl-sovereign-fiscal/source/lambda_function.py"
    text = p.read_text(encoding="utf-8")
    a, b = text.index("def carry_on("), text.index("def read_doc(")
    ns = {}
    exec(text[a:b], ns)
    return ns["carry_on"]


DOC = {"months": ["2025-11-01", "2025-12-01", "2026-01-01", "2026-02-01"],
       "countries": [{"name": "Japan", "hist": {"h_all_treas": [1190000.0, 1200000.0, 1210000.0, None]}},
                     {"name": "Belgium", "hist": {"h_all_treas": [400000.0, 500000.0, 510000.0, 520000.0]}},
                     {"name": "New one", "hist": {"h_all_treas": [1.0, 1.0, 1.0, 1.0]}}],
       "groups": [{"name": "Grand Total", "hist": {"h_all_treas": [9100000.0, 9200000.0, 9250000.0, 9300000.0]}}]}


def test_newer_months_join_only_where_the_sources_agree():
    s = {"Japan": [["2025-11", 1190.0], ["2025-12", 1200.4]], "Belgium": [["2025-12", 450.0]],
         "Grand Total": [["2025-12", 9201.0]]}
    out, carried, left = load()(s, DOC)
    assert out["Japan"][-1] == ["2026-01", 1210.0] and len(out["Japan"]) == 3
    assert out["Grand Total"][-1] == ["2026-02", 9300.0]
    assert out["Belgium"] == [["2025-12", 450.0]] and left == ["Belgium"]
    assert carried == ["Japan", "Grand Total"] and "New one" not in out


def test_nothing_to_join_leaves_the_history_alone():
    s = {"Japan": [["2026-02", 1.0]]}
    assert load()(dict(s), DOC)[0] == s
    assert load()(dict(s), {})[0] == s
