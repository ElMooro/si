"""World inflation and real rates (Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing
from my system"): BIS consumer prices, central bank policy rates and US dollar exchange rates (unrestricted use, BIS cited)."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-world-inflation')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 4 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_public_sources_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-world-inflation', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-world-inflation', 'source', 'wc_build.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= {'https://data.bis.org'} and 'cited as the source' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-world-inflation', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-world-inflation')


def test_page_reads_the_engine():
    page = text('world-inflation.html')
    js = text('jh-world-inflation.js')
    assert 'justhodl-world-inflation' in page and '/data/world-inflation.json' in js and 'Bank for International Settlements (BIS)' in page
