"""Earnings season scorecard (Khalid, 2026-12-16: "add whatever popular features from hedge fund and institutional
systems to my system"). justhodl-earnings-season reads Financial Modeling Prep only and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-earnings-season')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and 'all es_build tests pass' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_fmp():
    src = text('aws', 'lambdas', 'justhodl-earnings-season', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-earnings-season', 'source', 'es_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'financialmodelingprep.com', 'site.financialmodelingprep.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_bank_stays_private():
    src = text('aws', 'lambdas', 'justhodl-earnings-season', 'source', 'lambda_function.py')
    assert 'BANK = "earnings-season-bank/"' in src
    assert not re.search(r'BANK\s*=\s*"data/', src)


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-earnings-season', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-earnings-season')


def test_beats_builder_is_pure_and_written():
    """Khalid, 2026-12-16: flag beats and misses, a heat map, and runs of beats or misses in a row."""
    pure = text('aws', 'lambdas', 'justhodl-earnings-season', 'source', 'eb_build.py')
    src = text('aws', 'lambdas', 'justhodl-earnings-season', 'source', 'lambda_function.py')
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    assert 'BEATS_DOC = "data/earnings-beats.json"' in src and 'put_json(client, BEATS_DOC, beats)' in src
