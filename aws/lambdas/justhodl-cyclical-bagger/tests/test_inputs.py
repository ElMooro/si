"""The theme score is read under the name the supply engine gives it, a swing over almost no sales is no violence, a stock that no longer trades is left out."""
import importlib.util
import json
import os
import sys
import types
from pathlib import Path

os.environ.setdefault('AWS_DEFAULT_REGION', 'us-east-1')
kept = {k: sys.modules.get(k) for k in ('managed_secret',)}
sys.modules['managed_secret'] = types.SimpleNamespace(managed_secret=lambda *a, **k: 'x')
spec = importlib.util.spec_from_file_location('cyc_under_test', Path(__file__).resolve().parents[1] / 'source/lambda_function.py')
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)
for k, v in kept.items():
    sys.modules.pop(k, None)
    if v is not None:
        sys.modules[k] = v


def run():
    docs = {'data/supply-inflection.json': {'by_theme': {'SMH': {'composite_inflection_score': 75.3}}, 'signals': {'DRAM': {'score': 90}}}}
    base = dict(gm_trough=2.0, gm_now=40.0, om_trough=-30.0, om_now=30.0, om_swing_pp=60.0, ttmEPS_trough=-1, ttmEPS_now=2, eps_neg_to_pos=True, rev_scaling_x=2.0,
                rev_now=9e8, trough_date='2025-01-01', gm_rising_streak=4)
    saved = []
    M._read = lambda k: docs.get(k)
    M.discriminators = lambda s: dict(base, om_swing_pp=10313.2) if s == 'UEC' else dict(base)
    M.profile = lambda s: (5e9, 'Technology')
    M.survival = lambda s: (True, {})
    M.price_stage = lambda s, d: (None, None, None) if s in ('LTHM', 'NOVA', 'PLL') else (10.0, 9.0, 1.1)
    M.s3 = types.SimpleNamespace(put_object=lambda **k: saved.append(k))
    M.lambda_handler({}, None)
    return json.loads(saved[0]['Body'])


def test_run():
    d = run()
    rows = {r['ticker']: r for r in d['all_ranked']}
    mu = next(iter(d['full_20x_book']))
    assert mu['secular_catalyst_score'] == 0.75 and mu['secular_class'] == 'cycle+secular' and mu['acceleration_score'] is None
    assert not {'LTHM', 'NOVA', 'PLL'} & set(rows) and any('NOVA' in x for x in d['diagnostics'])
    assert d['stats']['full_20x'] > 50
