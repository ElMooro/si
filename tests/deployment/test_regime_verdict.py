"""One market regime decision (Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one unified
decision that takes all the info from various engines and process them and analyze them to come up with one single decision for
ex: risk on , risk off, inflation, deflation etc").

justhodl-regime-verdict reads other engines' documents, FRED and the warehouse's ICE BofA spreads. It starts nothing, sends
nothing and writes only its own three documents."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-regime-verdict')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '10 tests passed of 10' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_modules_and_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-regime-verdict', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'justhodl-data-proxy.raafouis.workers.dev', 'justhodl.ai'}, hosts
    for mod in ('rv_build.py', 'rv_math.py', 'rv_context.py'):
        pure = text('aws', 'lambdas', 'justhodl-regime-verdict', 'source', mod)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'datetime.now', 'import random'):
            assert word not in pure, (mod, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    writes = set(re.findall(r'"(data/regime-verdict[^"]*)"', src))
    assert writes == {'data/regime-verdict.json', 'data/regime-verdict/history.json', 'data/regime-verdict/_state.json'}, writes
    assert set(re.findall(r'put_json\(client, (\w+)', src)) == {'key', 'DOC', 'HIST', 'STATE'}


def test_weights_are_set_on_1996_2010_only():
    b = text('aws', 'lambdas', 'justhodl-regime-verdict', 'source', 'rv_build.py')
    assert 'TRAIN = ("1996-01", "2010-12")' in b and 'TEST_FROM = "2011-01"' in b
    assert 'g["train"] = stat(*TRAIN)' in b and 'if (t is not None and t >= T_MIN' in b


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-regime-verdict', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-regime-verdict')
