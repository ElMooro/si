"""Options are not shares, and a restated filing is not a second filing (Citadel $894B and Morgan Stanley $3.9T on 2026-12-21)."""
import importlib.util
import os
import sys
from pathlib import Path

os.environ.setdefault('AWS_DEFAULT_REGION', 'us-east-1')
ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / 'aws/shared')]
spec = importlib.util.spec_from_file_location('whales_under_test', Path(__file__).resolve().parents[1] / 'source/lambda_function.py')
W = importlib.util.module_from_spec(spec)
spec.loader.exec_module(W)


def row(sym, shares, value, filed='2026-11-14', put_call=''):
    return {'symbol': sym, 'shares': shares, 'value': value, 'acceptedDate': filed, 'finalLink': 'f/' + filed, 'putCallShare': put_call}


def test_option_lines_are_left_out():
    b = W.one_book([row('SPY', 10, 6000), row('SPY', 900, 540000, put_call='Put'), row('SPY', 500, 300000, put_call='Call'), row('SPY', 5, 3000, put_call='Share')])
    assert b == {'SPY': {'shares': 15.0, 'value': 9000.0}}


def test_a_restated_filing_replaces_the_first():
    first = [row('NVDA', 100, 1000), row('AAPL', 50, 500), row('CRM', 5, 50)]
    again = [row('NVDA', 110, 1100, '2026-11-25'), row('AAPL', 50, 500, '2026-11-25')]
    assert W.one_book(again + first) == {'NVDA': {'shares': 110.0, 'value': 1100.0}, 'AAPL': {'shares': 50.0, 'value': 500.0}}


def test_an_amendment_with_new_holdings_adds():
    b = W.one_book([row('NVDA', 100, 1000), row('AAPL', 50, 500), row('TSM', 7, 70, '2026-11-25')])
    assert b['NVDA']['shares'] == 100 and b['TSM']['shares'] == 7


def test_pages_are_read_into_one_book(monkeypatch=None):
    pages = [[row('A%d' % i, 1, 10) for i in range(100)], [row('SPY', 9, 90, put_call='Call'), row('B', 2, 20)]]
    asked = []
    W._get = lambda url, timeout=30: (asked.append(url), pages[len(asked) - 1])[1]
    b = W.fetch_positions('1', 2026, 3)
    assert len(b) == 101 and 'SPY' not in b and len(asked) == 2
