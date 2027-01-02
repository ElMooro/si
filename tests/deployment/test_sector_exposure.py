"""Sector exposure heat maps (Khalid, 2026-12-16: "Sector exposure Research needs visuals and heatmaps.").

justhodl-sector-exposure reads the asset performance bank, Financial Modeling Prep / Yahoo for sector index history
before the funds began, and the site's S&P 500 market map. It starts nothing and logs no signal. The sector tilt engine
moved from tick 4hourly (18:06 UTC) to daily-eve (22:00 UTC) so it reads that day's rotation (written 18:38 UTC)."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-sector-exposure')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '8 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-sector-exposure', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-sector-exposure', 'source', 'sx_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'query1.finance.yahoo.com',
                     'finance.yahoo.com', 'justhodl.ai'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    # the asset performance bank belongs to that engine: read it, never write it
    assert 'put_json(client, AP_BANK' not in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-sector-exposure', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-sector-exposure')


def test_sector_tilt_runs_after_rotation():
    fan = json.loads(text('config', 'fanout-manifest.json'))
    assert 'justhodl-sector-tilt' not in fan['ticks']['4hourly']
    assert 'justhodl-sector-tilt' in fan['ticks']['daily-eve']
    assert fan['assignment']['justhodl-sector-tilt']['ticks'] == ['daily-eve']


def test_page_and_desktop():
    html = text('sector-tilt.html')
    assert 'id="sx"' in html and 'jh-sector-exposure-visuals.js?v=' in html
    reg = json.loads(text('desktop', 'registry.json'))
    heat = [s for s in reg['sections'] if s['id'] == 'heatmaps'][0]
    assert any(i.startswith('page:/sector-tilt.html|') for i in heat['items'])
