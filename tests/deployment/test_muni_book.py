"""Muni book (Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop
until you add all of them one by one"): US muni yields from the largest muni index fund's daily holdings."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-muni-book')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 4 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_calls_only_blackrock_and_fred_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-muni-book', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-muni-book', 'source', 'mu_build.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) <= {'https://www.blackrock.com', 'https://api.stlouisfed.org', 'https://www.ishares.com', 'https://fred.stlouisfed.org'}
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'muni-book-bank/v1/' in src      # month-end holdings banked once


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-muni-book', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-muni-book')


def test_page_reads_the_engine():
    page = text('munis.html')
    js = text('jh-munis.js')
    assert 'justhodl-muni-book' in page and '/data/muni-book.json' in js
