"""Who is buying (Khalid, 2026-12-24 00:10 UTC): insiders since 2008 and big funds since 2013 from the private Sharadar bank.
The bank is licensed for personal use: its rows never reach a public file. justhodl-who-buys starts nothing."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-who-buys')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    for engine, want in (('justhodl-who-buys', '8 tests passed'), ('justhodl-sharadar-bank', 'OK')):
        run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', engine, 'tests', 'run_tests.py')],
                             capture_output=True, text=True, timeout=300)
        assert run.returncode == 0 and want in run.stdout + run.stderr, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_keeps_the_licence():
    src = text('aws', 'lambdas', 'justhodl-who-buys', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-who-buys', 'source', 'wb_build.py')
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'urlopen'):
        assert word not in src.lower(), word
    assert src.count('put(s3, ') == 4 and 'put(s3, HIST' in src and 'put(s3, DOC' in src and 'put(s3, ONE %' in src
    for word in ('ownername', 'transactionprice', 'shrunits'):          # no raw column is named where files are written
        assert word not in src, word


def test_the_bank_asks_sharadar_and_the_retail_tracker_asks_nasdaq():
    bank = text('aws', 'shared', 'sharadar_bank.py') + text('aws', 'shared', 'sharadar_api.py')
    assert 'api.sharadar.com' in bank and 'data.nasdaq.com' not in bank
    assert '/justhodl/sharadar/api-key' in bank
    assert 'import ndl_client as SB' in text('aws', 'shared', 'rtat_bank.py')
    assert "print(key" not in bank


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-who-buys', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-who-buys')


def test_page_and_menus():
    page = text('who-buys.html')
    assert 'jh-who-buys.js' in page and 'data-jh-own-order' in page
    js = text('jh-who-buys.js')
    assert '/data/who-buys.json' in js and '/data/who-buys/history.json' in js and '/data/who-buys/s/' in js
    assert re.search(r'id: "WBUY"', text('jh-chart-bbgo.js'))
    assert '/who-buys.html' in text('desktop', 'registry.json') and '/who-buys.html' in text('jh-tool-cats.js')
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js')
