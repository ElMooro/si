"""Per-stock fund ownership from SEC N-PORT (Khalid, 2026-11-30: "Per-stock mutual-fund ownership from SEC N-PORT",
"cover all asset classes not just stocks", "focus on the dollar flow in and out").

justhodl-fund-owners reads the warehouse only (the SEC bank's N-PORT archives), asks no provider, starts nothing, and
writes no CUSIP: the identifier lives in the run's scratch tables and nowhere else.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-fund-owners')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '9 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-fund-owners', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-fund-owners', 'source', 'fo_build.py')
    assert not re.findall(r'https?://', src + pure), 'the engine asks no provider'
    for word in ('urllib', 'requests', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'delete_object'):
        assert word not in src and word not in pure, word
    assert 'SEC_MANIFEST = "data/warm/sec-datasets/manifest.json"' in src and 'state.get("fingerprint") == finger' in src      # rebuilt only on a new archive
    for word in ('boto3', 'urllib', 'socket'):
        assert word not in pure, 'the arithmetic is pure: ' + word


def test_no_identifier_is_written():
    src = text('aws', 'lambdas', 'justhodl-fund-owners', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-fund-owners', 'source', 'fo_build.py')
    for cols in re.findall(r'(?:STOCK_COLS|FUND_COLS|HOLDER_COLS) = \[(.*?)\]', src + pure, re.S):
        for word in ('cusip', 'isin', 'sedol', 'lei', 'figi', 'sid', 'series'):
            assert '"%s"' % word not in cols.lower(), word
    assert 'scratch only: no CUSIP is written out' in pure and 'os.remove(db_path)' in src
    assert 'no_ids(p[col["SERIES_NAME"]])' in pure and 'SERIES_LEI' not in pure        # a name is cleaned of identifier-shaped words
    build = src.split('def build(')[1].split('def run(')[0]
    assert build.count('stocks, docs = [], {}') == 1 and 'cusip' not in build.split('stocks, docs = [], {}')[1].replace('(CUSIP to ticker)', '').lower(), 'no document is put together from a CUSIP'


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-fund-owners', 'config.json'))
    assert cfg['timeout'] == 900 and cfg['memory'] >= 3008 and cfg['ephemeral_storage'] >= 4096 and len(cfg['description']) <= 256
    sch = cfg['eventbridge_scheduler']
    assert sch['schedule_name'] == 'justhodl-fund-owners-daily' and sch['cron'] == 'cron(52 23 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-fund-owners')
