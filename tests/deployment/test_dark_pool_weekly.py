"""FINRA's dark-pool file, per stock (Khalid, 2026-11-30: "FINRA's dark-pool file").

justhodl-dark-pool-weekly is an engine: it reads the FINRA bank's copy of the OTC transparency weekly summary and the
warehouse's whole-market daily files, asks no provider, starts nothing, and says plainly that the file carries no side.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-dark-pool-weekly')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '6 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-dark-pool-weekly', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-dark-pool-weekly', 'source', 'dp_build.py')
    assert not re.findall(r'https?://', src + pure), 'no address is asked'
    for word in ('urllib', 'requests', 'boto3', 'socket'):
        assert word not in pure, 'the arithmetic is pure: ' + word
    for word in ('urllib', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'finra_si', 'ssm'):
        assert word not in src, word
    assert src.count('print(') == 1
    assert 'SRC = "data/warm/finra-full/src/otcMarket__weeklySummary.jsonl.gz"' in src                      # the FINRA bank's own key
    assert '"data/warm/polygon-full/grouped/%s/%s.json.gz", "data/warm/us-eod/grouped/%s/%s.json.gz"' in src  # the tape, then its stand-in
    eod = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py')
    assert 'OWN = ROOT + "grouped/%s/%s.json.gz"' in eod and 'MASSIVE = "data/warm/polygon-full/grouped/%s/%s.json.gz"' in eod


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-dark-pool-weekly', 'config.json'))
    assert cfg['memory'] == 3008 and cfg['timeout'] == 900 and len(cfg['description']) <= 256
    sch = cfg['eventbridge_scheduler']
    assert sch['schedule_name'] == 'justhodl-dark-pool-weekly-daily' and sch['cron'] == 'cron(17 3 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-dark-pool-weekly')
    assert not [s for s in man['schedules'] + man.get('rules', []) if s['name'] != sch['schedule_name'] and any('justhodl-dark-pool-weekly' in str(t.get('arn')) for t in s.get('targets', []))]


def test_it_says_the_file_has_no_side_and_writes_its_tables_by_name():
    src = text('aws', 'lambdas', 'justhodl-dark-pool-weekly', 'source', 'lambda_function.py')
    assert 'no side: dollars here are dollars traded, not bought or sold' in src
    assert 'put(STOCKS_KEY, writes[STOCKS_KEY][0])' in src and 'put(HEAD_KEY, writes[HEAD_KEY][0])' in src
    assert src.index('put(STOCKS_KEY, writes[STOCKS_KEY][0])') < src.index('put(HEAD_KEY, writes[HEAD_KEY][0])')   # the headline last
    assert 'if finger == state.get("fingerprint") and not dry and not event.get("force")' in src            # a day with nothing new costs a second
    for word in ('cusip', 'isin', 'figi', 'sedol'):
        assert '"%s"' % word not in src.lower() and ("'%s'" % word) not in src.lower(), word
