"""Earnings calls engine (Khalid, 2026-12-16: "Do we have a way to listening to earnings call live? If we do add to
the engine earnings").  justhodl-earnings-calls reads FMP's calendar, the SEC and fool.com's transcript index, and
starts nothing else."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-earnings-calls')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True,
                         text=True, timeout=180)
    assert run.returncode == 0 and 'all ec_build tests pass' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_its_sources():
    src = text('aws', 'lambdas', 'justhodl-earnings-calls', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-earnings-calls', 'source', 'ec_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'www.sec.gov', 'data.sec.gov',
                     'www.fool.com'}, hosts
    for word in ('urllib.request', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_sec_gets_a_declared_user_agent():
    src = text('aws', 'lambdas', 'justhodl-earnings-calls', 'source', 'lambda_function.py')
    assert 'SEC_UA = "JustHodl Research ' in src and '"User-Agent": SEC_UA' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-earnings-calls', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-earnings-calls')
