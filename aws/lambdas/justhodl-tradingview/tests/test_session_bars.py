"""The site's own session file fills the listed names whose own quote was not reached; nothing else."""
import gzip
import io
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT/'aws/lambdas/justhodl-tradingview/source'), str(ROOT/'aws/shared')]
import price_model
import session_bars

NOW = datetime(2026, 12, 23, 22, 0, tzinfo=timezone.utc)
DOC = {'session': '2026-12-23', 't': 1798036200, 'generated_at': '2026-12-23T21:55:28+00:00',
       'rows': {'SPY': [728.51, 734.8, 726.95, 734.44, 1.0, None, 1798059600000], 'BMW': [1, 1, 1, 9.0, 1, None, 1798059600000]}}


def old():
    return {'symbol': 'SPY', 'exchanges': ['AMEX'], 'value': 761.69, 'asof': '2026-09-18', 'chg_pct': 1.0, 'contract_version': price_model.CONTRACT,
            'replay': {}, 'evidence': {}, 'status': 'STALE', 'resolved_via': 'fmp:SPY'}


def test_unreached_listed_name_takes_the_session_price_and_drops_the_old_evidence():
    row = old()
    assert session_bars.apply(row, ('fmp', 'SPY'), DOC, NOW)
    assert (row['value'], row['asof'], row['status']) == (734.44, '2026-12-23', 'LIVE')
    assert not {'replay', 'evidence', 'contract_version', 'chg_pct'} & set(row)
    assert price_model.identity_for(row, {}) == ('fmp', 'SPY')
    assert row['calls_eligible'] is False


def test_foreign_missing_or_old_session_changes_nothing():
    for row, identity, doc, now in (
            ({**old(), 'symbol': 'BMW', 'exchanges': ['XETR']}, ('fmp', 'BMW'), DOC, NOW),
            (old(), ('fmp', 'NOPE'), DOC, NOW), (old(), ('yahoo', 'SPY'), DOC, NOW), (old(), ('fmp', 'SPY'), {}, NOW),
            (old(), ('fmp', 'SPY'), DOC, datetime(2026, 12, 29, tzinfo=timezone.utc))):
        before = json.dumps(row)
        assert not session_bars.apply(row, identity, doc, now)
        assert json.dumps(row) == before


def test_unreadable_file_is_empty_not_an_error():
    class S3:
        def __init__(self, raw): self.raw = raw
        def get_object(self, **k): return {'Body': io.BytesIO(self.raw)}
    assert session_bars.load(S3(b'no'), 'b') == {}
    assert session_bars.load(S3(gzip.compress(json.dumps(DOC).encode())), 'b')['session'] == '2026-12-23'


def chart(regular_time):
    t = [1797863400, 1797949800]
    return {'chart': {'error': None, 'result': [{'meta': {'symbol': '^GSPC', 'currency': 'USD', 'dataGranularity': '1d', 'range': '5d',
            'exchangeTimezoneName': 'America/New_York', 'instrumentType': 'INDEX', 'regularMarketTime': regular_time,
            'regularMarketPrice': 7318.07, 'longName': 'S&P 500'}, 'timestamp': t, 'indicators': {'quote': [{'close': [7349.16, None]}]}}]}}


def test_index_bar_without_a_close_takes_the_stated_price_of_that_same_day_only(monkeypatch):
    got = datetime(2026, 12, 23, 11, 56, tzinfo=timezone.utc)
    for stamp, value in ((1797975415, 7318.07), (1797890000, None)):
        monkeypatch.setattr(price_model, 'original', lambda *a: (chart(stamp), got))
        out = price_model.yahoo('^GSPC', {'bars': {}}, got.isoformat())
        assert out['value'] == value and out['asof'] == '2026-12-22' and out['prev'] == 7349.16
