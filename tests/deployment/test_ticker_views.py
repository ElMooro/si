"""Ticker views (Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats
missinf from my system"): the Fed Board's fitted curve; a section on yield-curve.html."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-ticker-views')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 1 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_public_sources_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-ticker-views', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-ticker-views', 'source', 'tk_build.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= set() and 'data/ticker-views/' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-ticker-views', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-ticker-views')


def test_page_reads_the_engine():
    page, sod, sp = text('symbol.html'), text('start-of-day.html'), text('jh-symbol-page.js')
    js = text('jh-ticker-views.js')
    assert 'jh-ticker-views.js' in page and 'jh-ticker-views.js' in sod and 's-book-views' in sod and 'JHTickerViews.into' in sp
    assert '/data/ticker-views/' in js and 'justhodl-ticker-views' in js
