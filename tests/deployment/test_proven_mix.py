"""Proven mix (Khalid, 2026-12-23 17:39 UTC: "Get creative and think of features and tools that would enhance my system even
further"): JustHodl's proven tools held together against a plain 60/40, weights set before the test, after costs. It reads only
documents the system already publishes, starts nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-proven-mix')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '4 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_bucket_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-proven-mix', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-proven-mix', 'source', 'px_build.py')
    assert not re.findall(r'https?://', src)
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'urlopen'):
        assert word not in src.lower(), word
    assert src.count('put_object(') == 1 and 'Key=DOC' in src


def test_weights_were_set_before_the_test():
    spec = importlib.util.spec_from_file_location('px_build_for_test', os.path.join(ENGINE, 'source', 'px_build.py'))
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    assert B.RULE['fitted'] is False and [m['w'] for m in B.MIXES][:3] == [{'sp': 0.6, 'bonds': 0.4}, {'picks': 0.6, 'bondmom': 0.4}, {'picks': 0.5, 'bondmom': 0.3, 'carry': 0.2}]


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-proven-mix', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-proven-mix')


def test_page_section():
    page = text('proven-tools.html')
    assert 'id="s-mix"' in page and 'id="pt-mix"' in page
    js = text('jh-proven-tools.js')
    assert '/data/proven-mix.json' in js and 'mixTable' in js
