"""Tariff tracker (Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg"):
the US effective tariff rate from Census, Treasury and BEA figures (US government, public domain)."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-tariffs')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 4 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_the_bank_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-tariffs', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-tariffs', 'source', 'tf_build.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= {'https://api.census.gov', 'https://www.census.gov', 'https://api.fiscaldata.treasury.gov', 'https://fiscaldata.treasury.gov', 'https://api.stlouisfed.org', 'https://fred.stlouisfed.org'} and 'Census' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-tariffs', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-tariffs')


def test_page_reads_the_engine():
    if os.path.exists(os.path.join(ROOT, 'tariffs.html')):
        page = text('tariffs.html')
        js = text('jh-tariffs.js')
        assert 'justhodl-tariffs' in page and '/data/tariffs.json' in js and 'Census' in page
