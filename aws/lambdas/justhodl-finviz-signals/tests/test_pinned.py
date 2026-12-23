"""A stock held at a takeover price is not a coil."""
import ast
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')
ns = {}
for node in ast.parse(SRC).body:
    if getattr(node, 'name', '') == 'is_pinned' or (isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', '') == 'PINNED'):
        exec(compile(ast.Module([node], []), 'fv', 'exec'), ns)


def test_pinned():
    for atr, vol in ((0.62, 0.53), (0.42, 0.40), (0.21, 0.17)):          # VRNS, PAYO, MKTX
        assert ns['is_pinned'](atr, vol)
    for atr, vol in ((0.87, 1.05), (1.4, 1.6), (0.5, 1.9), (None, 1.0)):  # VREX and ordinary quiet stocks
        assert not ns['is_pinned'](atr, vol)
    assert SRC.index('if is_pinned(') < SRC.index('coils.append(')
