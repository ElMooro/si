"""A feed of 13D / 13G stakes and insider Form 4s (Khalid, 2026-11-30).

justhodl-ownership-feed is an engine: it reads the stakes bank's months and the insider engine's document from the
warehouse, asks no provider, starts nothing, and gives no reason for a filing beyond the filing's own words.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-ownership-feed')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '6 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-ownership-feed', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-ownership-feed', 'source', 'of_build.py')
    assert not re.findall(r'https?://', src + pure), 'no address is asked'
    for word in ('urllib', 'requests', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'delete_object', 'edgar'):
        assert word not in src, word
    for word in ('urllib', 'requests', 'boto3', 'socket'):
        assert word not in pure, 'the arithmetic is pure: ' + word
    assert 'STAKES_PREFIX = "data/warm/stakes-harvest/months/"' in src and 'INSIDERS_KEY = "data/insider-trades-full.json"' in src
    bank = text('aws', 'lambdas', 'justhodl-stakes-harvest', 'source', 'lambda_function.py')
    assert 'ROOT = "data/warm/stakes-harvest/"' in bank and 'MONTH = ROOT + "months/%s.json.gz"' in bank                # the bank's own key
    assert src.count('print(') == 1 and 'state.get("fingerprint")' in src


def test_no_identifier_and_the_headline_last():
    src = text('aws', 'lambdas', 'justhodl-ownership-feed', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-ownership-feed', 'source', 'of_build.py')
    for cols in re.findall(r'(?:STAKE_COLS|INSIDER_COLS|STOCK_COLS) = \[(.*?)\]', src + pure, re.S):
        for word in ('cusip', 'isin', 'sedol', 'figi', 'lei'):
            assert '"%s"' % word not in cols.lower(), word
    assert src.index('put(FEED_KEY, writes[FEED_KEY][0])') < src.index('put(HEAD_KEY, writes[HEAD_KEY][0])')
    assert 'they give no reason beyond a 13D\'s own stated purpose' in src


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-ownership-feed', 'config.json'))
    assert cfg['timeout'] == 300 and len(cfg['description']) <= 256
    sch = cfg['eventbridge_scheduler']
    assert sch['schedule_name'] == 'justhodl-ownership-feed-daily' and sch['cron'] == 'cron(37 21 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-ownership-feed')
