"""Fed holdings and ICE BofA heat maps (Khalid, 2026-12-16: "add a heatmap to it and add it to bloomberg go", "Same for ice boa").

justhodl-fred-desk-heat reads FRED series the warehouse keeps, through the site's resolver, and writes data/soma-heat.json
and data/bofa-heat.json for securities-held-outright.html and ice-bofa-indices.html. It starts nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-fred-desk-heat')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '11 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_the_resolver():
    src = text('aws', 'lambdas', 'justhodl-fred-desk-heat', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'justhodl-data-proxy.raafouis.workers.dev'}, hosts
    for mod in ('fh_common.py', 'soma_heat.py', 'bofa_heat.py'):
        pure = text('aws', 'lambdas', 'justhodl-fred-desk-heat', 'source', mod)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in pure, (mod, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert set(re.findall(r'"(data/[a-z-]+\.json)"', src)) == {'data/soma-heat.json', 'data/bofa-heat.json'}


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-fred-desk-heat', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-fred-desk-heat')


def test_pages_go_and_desktop():
    for page, kind in (('securities-held-outright.html', 'soma'), ('ice-bofa-indices.html', 'bofa')):
        html = text(page)
        assert '/jh-fred-heat.js?v=' in html and "JHFredHeat.mount(window, '%s')" % kind in html
    go = text('jh-chart-bbgo.js')
    assert 'id: "SOMAHM"' in go and 'href: "/securities-held-outright.html#fh"' in go
    assert 'id: "BOFAHM"' in go and 'href: "/ice-bofa-indices.html#fh"' in go
    reg = json.loads(text('desktop', 'registry.json'))
    heat = [s for s in reg['sections'] if s['id'] == 'heatmaps'][0]
    assert any(i.startswith('page:/securities-held-outright.html|') for i in heat['items'])
    assert any(i.startswith('page:/ice-bofa-indices.html|') for i in heat['items'])
