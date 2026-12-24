"""Treasury auctions page and engine parts (Khalid, 2026-12-24 14:21 UTC: "improve the engine that track us treasury auctions daily
... compare those results to market tops with ample liquidity and to financial crisis and black swans with no liquidity")."""
import gzip
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-auction-desk')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'test_auction_lab.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '\nOK' in run.stderr, run.stderr[-1500:]


def test_pure_parts_stay_pure_and_one_known_host():
    for f in ('al_rows.py', 'al_stats.py', 'al_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('urllib', 'boto3', 'os.environ'):
        assert word not in text('aws', 'shared', 'market_events.py'), word
    assert set(re.findall(r'https?://([^/"\'{?%]+)', text(SRC, 'source', 'al_run.py'))) == {'query1.finance.yahoo.com'}


def test_the_page_comes_after_the_desk_and_cannot_fail_it():
    code = text(SRC, 'source', 'lambda_function.py')
    a, b = code.index('auction_delivery_store.publish(s3, BUCKET, out)'), code.index('al_run.run(')
    assert a < b and re.search(r'try:\n\s+every_sale\.update[^\n]+\n\s+lab = al_run\.run\(', code) and '"lab": lab' in code


def test_the_kept_years_before_2001():
    with open(os.path.join(ROOT, 'aws', 'ops', 'STAGED', 'ops_17302_early.json.gz'), 'rb') as fh:
        d = json.loads(gzip.decompress(fh.read()))
    rows = d['rows']
    assert len(rows) == 3394 and rows[0]['d'] == '1979-10-31' and rows[-1]['d'] < d['until'] == '2001-01-01'
    assert all(q['bn'] > 0 and q['k'] in 'BCTF' for q in rows) and d['ic']['notes'][0][0] == '2000-01' and d['ic']['notes'][-1][0] <= '2009-09'


def test_one_shared_list_of_dates():
    assert 'from market_events import' in text(SRC, 'source', 'al_stats.py') and 'def tops(' not in text(SRC, 'source', 'al_stats.py')
    assert 'data/market-events.json' in text(SRC, 'source', 'al_run.py')


def test_earlier_sales_of_a_bill_are_asked_for_by_date():
    """Treasury's plain list names a CUSIP once: the six-week bill of Oct 20 2026 vanished behind its nine-day sale of Nov 19"""
    import ast
    from datetime import datetime, timedelta, timezone
    code = text(SRC, 'source', 'lambda_function.py')
    fn = [n for n in ast.parse(code).body if isinstance(n, ast.FunctionDef) and n.name == 'fetch_td_span']
    asked, env = [], {'timedelta': timedelta, '_now': lambda: datetime(2026, 12, 24, tzinfo=timezone.utc), 'TD': 'T/'}
    env['_get_json'] = lambda u: asked.append(u) or [{'cusip': 'X'}]
    exec(compile(ast.Module(body=fn, type_ignores=[]), 'x', 'exec'), env)
    assert env['fetch_td_span'](75) == [{'cusip': 'X'}]
    assert 'dateFieldName=competitiveAuctionCloseDate&startDate=10/10/2026&endDate=12/24/2026' in asked[0]
    env['_get_json'] = lambda u: {'error': 1}
    try:
        env['fetch_td_span'](75)
    except ValueError:
        pass
    else:
        raise AssertionError('a broken answer must not pass')
    assert code.index('for r in fetch_td_span(75)') < code.index('_put_json(HIST_KEY, hist, gz=True)')     # kept in the desk's bank
