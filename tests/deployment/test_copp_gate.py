"""The Copp switch (Khalid, 2027-01-02: "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp", the
same for the stock's sector fund and the stock itself, and "never suggest buying a stock or etf whdn Dxy rising in Coppock")."""
import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
FN = 'justhodl-copp-gate'


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', FN, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and run.stdout.count('ok test_') == 6, run.stdout[-600:] + run.stderr[-600:]


def test_daily_schedule_and_manifest_agree():
    cfg = json.loads(text('aws', 'lambdas', FN, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256 and sch['cron'] == 'cron(5 12 * * ? *)'
    row = next(x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name'])
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:' + FN)


def test_it_starts_nothing_and_keeps_the_bank_private():
    src = text('aws', 'lambdas', FN, 'source', 'lambda_function.py') + text('aws', 'lambdas', FN, 'source', 'cg_build.py') + text('aws', 'shared', 'copp_gate.py')
    for word in ('.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'place_order', 'financialmodelingprep'):
        assert word not in src.lower(), word
    assert 'put(BANK' in src and 'public=False' in src
