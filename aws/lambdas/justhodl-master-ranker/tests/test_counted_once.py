"""TK and CLNE, 2026-12-23: compound was worked from deep_value and pead, which were added again on their own."""
import ast
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / 'aws/shared'))
import ranker_numeric  # noqa: E402

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')
ns = {}
for node in ast.parse(SRC).body:
    if isinstance(node, ast.FunctionDef) and node.name in ('scoring_systems', 'synthesize_rationale'):
        exec(compile(ast.Module([node], []), 'ranker', 'exec'), ns)
TK = {'compound': {'score': 285.1, 'n_systems': 2, 'systems': ['deep_value', 'pead']}, 'deep_value': {'score': 95.1}, 'pead': {'score': 95.0}}


def test_compound_is_not_added_beside_its_own_parts():
    e = ranker_numeric.evidence(ns['scoring_systems'](TK), {})
    assert [c['system'] for c in e['contributions']] == ['deep_value', 'pead'] and e['score'] == 121.4


def test_compound_scores_where_its_parts_do_not():
    alone = {'compound': dict(TK['compound'], systems=['insider', 'smart_money']), 'insider': {'n_insiders': 3}}
    assert ns['scoring_systems'](alone) is alone
    assert ns['scoring_systems']({'pead': {'score': 1}}) == {'pead': {'score': 1}}


def test_the_sentence_counts_the_engines_that_gave_points():
    assert ns['synthesize_rationale']('CNC', {'deep_value': {'score': 100}, 'fmp_ratios': {}}, 110.2, ['deep_value']).startswith('1 systems agree (compound=110.2) [deep_value]')
