"""Every US-listed fund's flows and holdings (Khalid, 2026-11-29: "add these to my system from as many sources as
possible: etf flows and holding ... i want to implement it to the fullest").

justhodl-etf-universe reads the warehouse only: the issuers' own figures kept by justhodl-etf-bank, ETF Global's daily
files and profiles in the Polygon bank, FMP's whole-universe holdings file. The keys it reads are the keys those banks
write; it asks no provider, starts nothing and publishes no identifier.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-universe')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '23 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'eu_build.py')
    assert not re.findall(r'https?://', src + pure), 'no address is asked'
    for word in ('urllib', 'requests', 'boto3', 'socket'):
        assert word not in pure, 'the arithmetic is pure: ' + word
    for word in ('urllib', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard'):
        assert word not in src, word
    assert src.count('print(') == 1


def test_what_it_reads_is_what_the_banks_write():
    src = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'lambda_function.py')
    bank = text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'lambda_function.py')
    assert 'LEDGER = "data/warm/etf-bank/ledger/%s.json.gz"' in src and 'ROOT = "data/warm/etf-bank/"' in bank and 'LEDGER = ROOT + "ledger/%s.json.gz"' in bank
    assert 'ISSUER_HOLDINGS = "data/warm/etf-bank/holdings/"' in src and 'HOLDINGS = ROOT + "holdings/%s.json.gz"' in bank
    more = text('aws', 'lambdas', 'justhodl-etf-issuers', 'source', 'lambda_function.py')
    assert 'MORE_HOLDINGS = "data/warm/etf-issuers/holdings/"' in src and 'ROOT = "data/warm/etf-issuers/"' in more and 'HOLDINGS = ROOT + "holdings/%s.json.gz"' in more      # the second bank's own key
    assert 'is_us = B.us_by_price if d.get("place") == "price" else B.us_line' in src and '"place": "price"' in more            # a file that gives no exchange is told by currency and price
    assert 'r["c"] = B.line_class(' in src and '"classes": res["classes"]' in src                                                # every line has a class; flows are summed by class
    for name in re.findall(r'ISSUERS = \(([^)]*)\)', src)[0].replace('"', '').split(', '):
        assert 'Source("%s", dry)' % name in bank, name                # every issuer ledger read is one the bank keeps
    assert 'Source("fmp", dry)' in bank and 'ISSUERS + ("fmp",)' in src
    assert '"columns": ["date", "nav", "shares", "net_assets"]' in bank  # the row order series_issuer() reads
    # ETF Global's rows in the Polygon bank, as the leaders engine also reads them
    leaders = text('aws', 'lambdas', 'justhodl-leaders', 'source', 'lambda_function.py')
    assert 'data/warm/polygon-bank/etf-global-fund-flows/' in leaders and 'ETFG_FLOWS = "data/warm/polygon-bank/etf-global-fund-flows-by-date/"' in src
    pure = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'eu_build.py')
    for field in ('effective_date', 'processed_date', 'fund_flow', 'shares_outstanding', 'nav'):
        assert field in pure and field in leaders, field


def test_no_identifier_is_published():
    src = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'lambda_function.py')
    for word in ('cusip', 'isin', 'figi', 'sedol'):
        assert '"%s"' % word not in src.lower(), word
    # FMP's holdings file is read by column position for the fields kept: symbol, name, shares, asset, weight, value, date
    assert 'head[:5] != ["symbol", "name", "sharesNumber", "asset", "weightPercentage"]' in src
    assert 'head.index("marketValue"), head.index("lastUpdated")' in src


def test_schedule_is_once_a_day_after_the_bank():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-universe', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(12 12 * * ? *)' and cfg['timeout'] == 900 and len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    bank = json.loads(text('aws', 'lambdas', 'justhodl-etf-bank', 'config.json'))['eventbridge_scheduler']['cron']
    assert bank == 'cron(40 11 * * ? *)'
