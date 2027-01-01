"""Moves (Khalid, 2026-12-25: "the app should be about displaying data and moves more than tools ... Unusual activity anywhere in
the system"). justhodl-moves measures what the system already keeps, starts nothing, asks no AI and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-moves')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0, run.stderr[-1500:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) == {'api.fiscaldata.treasury.gov', 'home.treasury.gov', 'justhodl-data-proxy.raafouis.workers.dev'}
    for f in ('mv_core.py', 'mv_list.py', 'mv_money.py', 'mv_board.py', 'mv_maps.py', 'mv_assets.py', 'mv_world.py', 'mv_credit.py', 'mv_inflows.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in code.lower(), word


def test_once_a_day_and_in_the_manifest():
    sch = json.loads(text(SRC, 'config.json'))['eventbridge_scheduler']
    row = [r for r in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if r['name'] == sch['schedule_name']]
    assert len(row) == 1 and row[0]['expr'] == sch['cron'] == 'cron(52 23 * * ? *)'
