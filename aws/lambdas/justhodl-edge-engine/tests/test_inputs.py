"""Net liquidity takes the Treasury's cash off; no crypto index or ended series is scored; no input means no reading."""
import importlib.util
import os
import sys
import types
from pathlib import Path

os.environ.setdefault('AWS_DEFAULT_REGION', 'us-east-1')
ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / 'source'


def load(series, urls=None):
    keep = {k: sys.modules.get(k) for k in ('api_auth', '_sentry_lite', 'managed_secret', 'polygon_bankfirst', 'url_cors', 'calibration', '_fred_shim')}
    for name, attrs in {'api_auth': {'authorize': lambda *a, **k: ({}, None)}, '_sentry_lite': {'track_errors': lambda f: f},
                        'managed_secret': {'managed_secret': lambda *a, **k: 'x'}, 'polygon_bankfirst': {'install': lambda: None},
                        'url_cors': {'once': lambda f: f}, '_fred_shim': {},
                        'calibration': {'get_calibration': None, 'blend_score': lambda s: {
                            'value': sum(v for v in s.values() if v is not None) / max(1, sum(v is not None for v in s.values())),
                            'raw_value': 0, 'contributions': [], 'is_calibrated': False, 'n_calibrated': 0}}}.items():
        m = types.ModuleType(name)
        m.__dict__.update(attrs)
        sys.modules[name] = m
    try:
        spec = importlib.util.spec_from_file_location('edge_under_test', SRC / 'lambda_function.py')
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        for k, v in keep.items():
            sys.modules.pop(k, None)
            if v is not None:
                sys.modules[k] = v
    m.fred = lambda sid: series.get(sid)
    m.hget = lambda url, timeout=10: (urls.append(url) if urls is not None else None)
    return m


def test_net_liquidity_takes_off_the_treasury_cash():
    e = load({'WALCL': 6749700.0, 'WTREGEN': 849000.0, 'RRPONTSYD': 0.262}).engine_liquidity()
    assert e['net_liquidity_b'] == 5900.4 and e['score'] == 50 and e['signal'] == 'NEUTRAL'
    assert load({'WALCL': 6749700.0, 'RRPONTSYD': 0.262}).engine_liquidity()['net_liquidity_b'] is None


def test_mood_uses_no_crypto_index_and_no_ended_series():
    asked = []
    e = load({'BAMLH0A0HYM2': 3.58, 'TEDRATE': 0.09}, asked).engine_sentiment()
    assert asked == [] and e['fear_greed'] is None and e['ted_spread'] is None
    assert e['score'] == 50 and e['signal'] == 'NEUTRAL'


def test_no_input_is_no_reading():
    m = load({})
    for part in (m.engine_options, m.engine_sentiment, m.engine_earnings, m.engine_liquidity, m.engine_correlation):
        e = part()
        assert e['score'] is None and e['signal'] == 'NO_READING', part.__name__


def test_missing_part_is_left_out_of_the_average():
    m = load({'VIXCLS': 14.0, 'VXVCLS': 16.0, 'BAMLH0A0HYM2': 2.5, 'GS10': 4.97, 'GS2': 4.68})
    saved = []
    m.boto3 = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace(put_object=lambda **k: saved.append(k)))
    m.lambda_handler({}, None)
    import json
    d = json.loads(saved[0]['Body'])
    assert d['composite_score'] == 60 and d['regime'] == 'NEUTRAL' and d['calibration']['n_signals'] == 3
    m.fred = lambda sid: {'VIXCLS': 14.0}.get(sid)
    m.lambda_handler({}, None)
    d = json.loads(saved[1]['Body'])
    assert d['composite_score'] is None and d['regime'] == 'NO_READING'
