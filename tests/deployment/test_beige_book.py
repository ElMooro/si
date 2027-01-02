"""Beige Book tone (Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from
bloomberg"): every Fed Beige Book since 1970 scored with JustHodl's own word lists; the text stays in the private bank."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-beige-book')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 6 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_calls_only_the_fed_fred_and_fmp_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-beige-book', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-beige-book', 'source', 'bb_build.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) <= {'https://www.minneapolisfed.org', 'https://www.federalreserve.gov', 'https://api.stlouisfed.org',
                                                            'https://fred.stlouisfed.org', 'https://financialmodelingprep.com', 'https://site.financialmodelingprep.com'}
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'beige-book-bank/v1/' in src and '"texts"' not in text('jh-beige-book.js')     # report text stays private


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-beige-book', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-beige-book')


def test_page_reads_the_engine():
    page = text('beige-book.html')
    js = text('jh-beige-book.js')
    assert 'justhodl-beige-book' in page and '/data/beige-book.json' in js and 'Minneapolis' in page
