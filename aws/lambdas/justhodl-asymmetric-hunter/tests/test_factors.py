"""The leaders test reads the theme's median P/S under the name Layer 3 gives it; a theme no supply series covers has no supply reading."""
import importlib.util
import os
import sys
import types
from pathlib import Path

os.environ.setdefault('AWS_DEFAULT_REGION', 'us-east-1')
kept = sys.modules.get('managed_secret')
sys.modules['managed_secret'] = types.SimpleNamespace(managed_secret=lambda *a, **k: 'x')
spec = importlib.util.spec_from_file_location('hunter_under_test', Path(__file__).resolve().parents[1] / 'source/lambda_function.py')
H = importlib.util.module_from_spec(spec)
spec.loader.exec_module(H)
sys.modules.pop('managed_secret')
if kept is not None:
    sys.modules['managed_secret'] = kept


def cand(etf, ps):
    return {'ticker': 'X', 'theme_etf': etf, 'theme_name': etf, 'theme_phase': 'EMERGING', 'tier': 2, 'ticker_data': {'asymmetry_score': 60.0},
            'theme_stats': {'p_s_mu': ps}, 'layer1_theme': {'phase': 'EMERGING', 'phase_score': 50}}


SUPPLY = {'by_theme': {'SMH': {'composite_inflection_score': 75.3, 'top_signals': [{'signal': 'DRAM', 'score': 90}]}}}


def test_leaders_test_follows_the_median():
    assert [H.score_primary_inflated({'p_s_mu': v}) for v in (1.8, 6.4, 8.75, 15.07)] == [20.0, 50.0, 75.0, 90.0]
    assert H.score_primary_inflated({}) is None and H.score_primary_inflated(None) is None


def test_a_theme_without_supply_series_has_no_reading_and_no_points():
    r = H.score_candidate(cand('CIBR', 15.07), SUPPLY, fetch_earnings=False)
    assert r['factors']['supply_inflection'] is None and r['factors']['primary_inflated'] == 90.0
    assert r['asymmetric_score'] == round(.2 * 60.5 + .15 * 90 + .25 * 60 + .1 * 40, 1)
    s = H.score_candidate(cand('SMH', 8.75), SUPPLY, fetch_earnings=False)
    assert s['factors']['supply_inflection'] == 75.3 and s['supply_signals'][0]['signal'] == 'DRAM'
