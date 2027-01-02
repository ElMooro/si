"""One engine has no agreement figure, and the upside is read under the name the opportunity engine gives it."""
import re
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / 'source/lambda_function.py').read_text(encoding='utf-8')


def test_agreement_needs_two_engines():
    line = re.search(r'"agreement_pct": (.+?),   #', SRC).group(1)
    assert eval(line, {}, {'agree': .5, 'dirs': [1]}) is None and eval(line, {}, {'agree': .5, 'dirs': []}) is None
    assert eval(line, {}, {'agree': .75, 'dirs': [1, 1, 1, -1]}) == 75


def test_upside_name():
    line = re.search(r'"upside_pct": (next\(.+?\)), +#', SRC).group(1).rstrip(',')
    assert eval(line, {'r': {'undervalued_pct': 49.9}}) == 49.9 and eval(line, {'r': {'undervalued_pct': 0}}) == 0 and eval(line, {'r': {}}) is None
