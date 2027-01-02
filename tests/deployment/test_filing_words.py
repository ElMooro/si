"""Filing word trends (Khalid, 2027-01-01 17:00 and 17:03 UTC: "add any features that would enhance my system", "Also all the important
and popular fetaures from these platforms to my system"): SEC EDGAR full-text search (public domain), the S&P 500 from Shiller's data set
and the index bank."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-filing-words')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 3 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_public_sources_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-filing-words', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-filing-words', 'source', 'fw_build.py') + text('aws', 'lambdas', 'justhodl-filing-words', 'source', 'fw_calls.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= {'https://efts.sec.gov', 'https://raw.githubusercontent.com', 'https://financialmodelingprep.com'} and 'fmp_guard.install()' in src and 'from edgar import USER_AGENT' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-filing-words', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-filing-words')


def test_page_reads_the_engine():
    page = text('filing-words.html')
    js = text('jh-filing-words.js')
    assert 'justhodl-filing-words' in page and '/data/filing-words.json' in js and 'EDGAR full-text search' in page
