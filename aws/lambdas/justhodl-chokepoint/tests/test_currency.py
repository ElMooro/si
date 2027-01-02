"""A dollar market value is not divided by accounts in another money (TSM P/E 1.05, SKHY 0.0 on 2026-12-23)."""
import ast
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')
ns = {}
for node in ast.parse(SRC).body:
    if isinstance(node, ast.FunctionDef) and node.name == 'usd_multiple':
        exec(compile(ast.Module([node], []), 'choke', 'exec'), ns)


def test_multiple_only_in_dollars():
    f = ns['usd_multiple']
    assert f({'revenue_currency': 'TWD', 'pe': 1.05}, 'pe') is None
    assert f({'revenue_currency': 'USD', 'pe': 31.0}, 'pe') == 31.0 and f({'pe': 12.0}, 'pe') == 12.0
    assert SRC.count('usd_multiple(_r, "') == 2 and SRC.count('and _in_usd') == 2
