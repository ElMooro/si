"""Company book (Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop
until you add all of them one by one"): sales by product line and place, management and pay, listings, from his FMP plan."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-company-book')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '8 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_calls_only_fmp_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-company-book', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-company-book', 'source', 'cb_build.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) <= {'https://financialmodelingprep.com', 'https://site.financialmodelingprep.com', 'https://www.sec.gov'}
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'company-book-bank/v1/' in src      # FMP's answers stay in the private bank


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-company-book', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-company-book')


def test_page_reads_the_engine():
    page = text('company-book.html')
    js = text('jh-company-book.js')
    assert 'justhodl-company-book' in page and '/data/company-book.json' in js and '/data/company-book/t/' in js
