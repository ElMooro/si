"""One book for the big managers: data/whales.json says what the institutions documents say, field for field, and keeps
the fields its readers use. (Until 2026-12-24 this file tested the reading of a provider's extract; the engine no longer
reads one. Options, restated filings, splits and new listings are tested in justhodl-institutions.)"""
import importlib.util
import json
import os
from io import BytesIO
from pathlib import Path
import sys

os.environ.setdefault('AWS_DEFAULT_REGION', 'us-east-1')
ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / 'aws/shared')]
spec = importlib.util.spec_from_file_location('whales_under_test', Path(__file__).resolve().parents[1] / 'source/lambda_function.py')
W = importlib.util.module_from_spec(spec)
spec.loader.exec_module(W)
COLS = ['manager', 'shares', 'value_usd', 'pct_of_book', 'change_sh', 'change_usd', 'status']


def docs():
    ms = [{'cik': int(c), 'n': 10, 'value': 10 ** 10 - i, 'net': 7_000_000, 'comparable': True} for i, (c, _n) in enumerate(W.WHALES + W.BANKS)]
    ms = [m for m in ms if m['cik'] != 1517137]                                     # Starboard filed nothing
    a, b, bank = 1067983, 2026053, 895421
    table = {'period': '2026-09-30', 'columns': COLS, 'stocks': {
        'NVDA': {'sec': 'Technology', 'etf': False, 'h': [[bank, 9, 900_000_000, 1.0, 4, 400_000_000, 'added'], [a, 5, 500_000_000, 2.0, 3, 300_000_000, 'new'], [b, 1, 100_000_000, 1.0, 0, 0, 'unchanged']]},
        'CRM': {'sec': 'Technology', 'etf': False, 'h': [[b, 0, 0, 0.0, -2, -200_000_000, 'closed'], [a, 3, 50_000_000, 0.1, 1, 1_000_000, 'added']]},
        'SPUN': {'sec': 'Energy', 'etf': False, 'h': [[a, 5, 80_000_000, 0.5, 5, 80_000_000, 'new listing']]}}}
    return {'period': '2026-09-30', 'prior': '2026-06-30', 'generated_at': 'x', 'version': '1.3.0', 'managers': ms}, table


class S3:
    def __init__(self, files):
        self.files, self.out = files, {}

    def get_object(self, Bucket, Key):
        return {'Body': BytesIO(json.dumps(self.files[Key]).encode())}

    def put_object(self, **k):
        self.out[k['Key']] = json.loads(k['Body'])


def run(followed, table):
    W.S3 = S3({W.FOLLOWED_KEY: followed, W.FOLLOWED_STOCKS_KEY: table})
    W.lambda_handler({}, None)
    return W.S3.out[W.OUT_KEY]


def test_the_document_says_what_the_filings_say():
    d = run(*docs())
    n = d['stocks']['NVDA']
    assert (n['net_flow_usd'], n['conviction_flow_usd']) == (700_000_000, 300_000_000), 'a bank stays out of the conviction figure'
    assert n['n_holders'] == 3 and n['whale_value_usd'] == 1_500_000_000 and n['new_by'] == ['Berkshire Hathaway'] and n['sector'] == 'Technology'
    assert 'Morgan Stanley (bank)' in n['buyers']
    assert d['stocks']['CRM']['exit_by'] == ['Pershing Square Capital'] and d['stocks']['CRM']['buyers'] == [], 'a move under the floor is not listed'
    assert 'SPUN' not in d['stocks'], 'a new listing is not buying'
    assert d['quarter'] == '2026Q3' and d['failed'] == ['Starboard Value'] and d['n_whales_ok'] == len(W.WHALES + W.BANKS) - 1
    berk = next(w for w in d['whales'] if w['cik'] == '0001067983')
    assert berk['total_value_usd'] == 10 ** 10 and berk['net_flow_usd'] == 7_000_000, 'every move counts, not the eight largest'
    assert [r['symbol'] for r in d['boards']['fresh_accumulation']] == ['NVDA'] and [r['symbol'] for r in d['boards']['full_distribution']] == ['CRM']


def test_every_field_the_readers_use_is_still_there():
    d = run(*docs())
    assert {'generated_at', 'quarter', 'n_whales_ok', 'n_failed', 'failed', 'n_stocks_moved', 'boards', 'whales', 'sector_flows', 'breadth_buying', 'breadth_selling', 'cross_coverage', 'stocks', 'method', 'honesty'} <= set(d)
    assert set(d['boards']) == {'whale_inflow_leaders', 'whale_outflow_leaders', 'fresh_accumulation', 'full_distribution'}
    assert d['fresh_accumulation'] == d['boards']['fresh_accumulation'] and d['whale_inflow_leaders'] == d['boards']['whale_inflow_leaders'], 'where justhodl-katlin looks'
    assert {'name', 'cik', 'custodial', 'quarter', 'n_positions', 'total_value_usd', 'n_moves', 'net_flow_usd', 'top_moves'} <= set(d['whales'][0])


def test_two_quarters_never_mix():
    followed, table = docs()
    table['period'] = '2026-12-31'
    try:
        run(followed, table)
    except RuntimeError as e:
        assert 'last file stands' in str(e) and W.S3.out == {}
    else:
        raise AssertionError('documents of two quarters were joined')
