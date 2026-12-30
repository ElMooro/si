"""New issues (Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop
until you add all of them one by one"): new bond deals of S&P 500 companies from their own SEC term sheets."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-new-issues')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 6 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_calls_only_sec_and_fmp_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-new-issues', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-new-issues', 'source', 'ni_build.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) <= {'https://www.sec.gov', 'https://financialmodelingprep.com', 'https://site.financialmodelingprep.com'}
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'new-issues-bank/v1/' in src      # term sheets read once and kept privately


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-new-issues', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-new-issues')


def test_page_reads_the_engine():
    page = text('new-issues.html')
    js = text('jh-new-issues.js')
    assert 'justhodl-new-issues' in page and '/data/new-issues.json' in js
