"""The Sharadar page (Khalid, 2026-12-24 01:57 UTC). The figures are licensed to him alone: the desk engine answers one caller, writes
nothing public and starts nothing; the public coverage document holds counts only."""
import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
FN = 'justhodl-sharadar-desk'


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', FN, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and 'OK' in run.stderr, run.stderr[-800:]


def test_one_caller_nothing_public_nothing_started():
    src = text('aws', 'lambdas', FN, 'source', 'lambda_function.py')
    handler = src[src.index('def lambda_handler'):]
    assert handler.index('private_http_denied') < handler.index('serve(path')
    assert 'public=True' not in src and 'put_object' not in src and '"data/' not in src
    for word in ('.invoke(', 'put_events', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    cfg = json.loads(text('aws', 'lambdas', FN, 'config.json'))
    assert len(cfg['description']) <= 256 and 'eventbridge_scheduler' not in cfg


def test_coverage_is_counts_and_daily():
    cover = text('aws', 'shared', 'sharadar_cover.py')
    assert cover.count('public=True') == 1 and 'C.light(s3, st' in text('aws', 'lambdas', 'justhodl-sharadar-bank', 'source', 'lambda_function.py')


def test_the_owner_route_is_the_only_way_in():
    js = text('cloudflare', 'workers', 'justhodl-data-proxy', 'src', 'sharadar-desk.js')
    assert 'lambda-url.us-east-1.on.aws' in js
    assert 'lambda-url' not in text('jh-sharadar.js') + text('sharadar.html')
