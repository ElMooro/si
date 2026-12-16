"""Crisis Plumbing Research visuals (Khalid, 2026-12-16: "I think this engine needs your attention and you need to add
visuals to help digest the data easier").

justhodl-crisis-plumbing-visuals turns the research packet and the warehouse histories already in the system into
monthly series since 1996, stress ranks and a heat map. Free sources only; it starts nothing and asks no AI."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-crisis-plumbing-visuals')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def minute(expr):
    parts = expr.split('(')[1].split()
    return int(parts[1]) * 60 + int(parts[0])


def test_engine_tests_pass():
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, 'aws', 'shared'))
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300, env=env)
    assert run.returncode == 0 and ' tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_free_sources_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-crisis-plumbing-visuals', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-crisis-plumbing-visuals', 'source', 'cpv_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'justhodl-data-proxy.raafouis.workers.dev', 'www.financialresearch.gov'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('anthropic', 'openai', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'wsts'):
        assert word not in src.lower(), word


def test_schedule_after_the_packet_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-crisis-plumbing-visuals', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-crisis-plumbing-visuals')
    packet = [x for x in man['rules'] if x['name'] == 'justhodl-crisis-plumbing-refresh']
    assert len(packet) == 1 and minute(packet[0]['expr']) + 20 <= minute(sch['cron'])


def test_page_draws_the_visuals_above_the_measurements():
    page = text('crisis.html')
    assert page.index('/jh-plumbing-research.js') < page.index('/jh-crisis-plumbing-visuals.js')
    js = text('jh-crisis-plumbing-visuals.js')
    assert "getElementById('plumbing-research')" in js and "insertBefore" in js
