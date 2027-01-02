"""FRED cache refresher (2026-12-17). data/fred-cache.json had not been written since 2026-09-18 (the daily
report moved to its own stores and its old cache writer stopped running), yet the shared FRED shim and
several engines kept reading it. justhodl-fred-cache refetches its series daily; the shim serves a series
only when it was fetched within 26 hours (tests/deployment/test_fred_shim_freshness.py)."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-fred-cache')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '4 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_only_fred_and_writes_only_its_two_documents():
    src = text('aws', 'lambdas', 'justhodl-fred-cache', 'source', 'lambda_function.py')
    assert set(re.findall(r'https?://([^/"\']+)', src)) == {'api.stlouisfed.org'}
    assert set(re.findall(r'"(data/[a-z-]+\.json)"', src)) == {'data/fred-cache.json', 'data/fred-cache-status.json'}
    assert 'import _fred_shim' not in src  # its own fetches must reach FRED, never the cache it rebuilds
    for word in ('lambda_client', '.invoke(', 'put_events', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    pure = text('aws', 'lambdas', 'justhodl-fred-cache', 'source', 'fc_build.py')
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-fred-cache', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-fred-cache')
