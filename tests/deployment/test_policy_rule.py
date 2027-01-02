"""Fed policy rule monitor (Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats
missinf from my system"): FRED and the public Shiller S&P 500 file; a section on central-banks.html."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-policy-rule')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 1 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_public_sources_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-policy-rule', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-policy-rule', 'source', 'pr_build.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= {'https://api.stlouisfed.org', 'https://raw.githubusercontent.com'} and 'GDPPOT' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-policy-rule', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-policy-rule')


def test_page_reads_the_engine():
    page = text('central-banks.html')
    js = text('jh-policy-rule.js')
    assert 'jh-policy-rule.js' in page and '/data/policy-rule.json' in js and 'justhodl-policy-rule' in js and 's-rule' in page
