"""What every US-listed fund holds, line by line, and what it bought and sold (Khalid, 2026-12-15: "Anything to track
institutional foot print and what they buying and what their selling and etf composition etc. I always want to be
aligned to smart money" ... "Add ETF holdings").

justhodl-etf-holdings reads only the warehouse: every line justhodl-etf-universe keeps of each fund's newest holdings
file, and the universe's fund and stock tables. It asks no provider, starts nothing, and publishes no identifier.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-holdings')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-etf-holdings', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-holdings', 'source', 'eh_build.py')
    assert not re.findall(r'https?://', src) and not re.findall(r'https?://', pure)
    for word in ('urllib', 'http.client', 'boto3', 'socket', 'os.environ', 'requests'):
        assert word not in pure, 'the arithmetic is pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'managed_secret', 'api_key', 'apikey'):
        assert word not in src.lower(), word
    assert not re.search(r'cusip|isin|sedol|figi', src + pure, re.I)


def test_it_reads_the_lines_the_universe_keeps():
    uni = text('aws', 'lambdas', 'justhodl-etf-universe', 'source', 'lambda_function.py')
    src = text('aws', 'lambdas', 'justhodl-etf-holdings', 'source', 'lambda_function.py')
    assert 'blobs[WARM + "holdings/%s.json.gz" % safe(t)]' in uni and 'WARM = "data/warm/etf-universe/"' in uni
    assert 'LINES = "data/warm/etf-universe/holdings/%s.json.gz"' in src
    cols = '"columns": ["ticker", "name", "weight_pct", "shares", "value_usd", "class", "us", "key"]'
    assert cols in uni
    assert 'def safe(t):\n    return re.sub(r"[^A-Z0-9.\\-]", "_", str(t).upper())[:24]' in uni and 'def safe(t):\n    return re.sub(r"[^A-Z0-9.\\-]", "_", str(t).upper())[:24]' in src


def test_schedule_is_once_a_day_after_the_universe_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-holdings', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(40 12 * * ? *)' and cfg['timeout'] == 900 and len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-etf-holdings')
    uni = json.loads(text('aws', 'lambdas', 'justhodl-etf-universe', 'config.json'))['eventbridge_scheduler']['cron']
    minute = lambda c: int(c.split('(')[1].split()[1]) * 60 + int(c.split('(')[1].split()[0])      # noqa: E731
    assert minute(uni) + 20 <= minute(sch['cron'])


def test_sp500_funds_first():
    pure = text('aws', 'lambdas', 'justhodl-etf-holdings', 'source', 'eh_build.py')
    assert 'SP500 = ("SPY", "IVV", "VOO", "SPYM", "SPLG")' in pure
