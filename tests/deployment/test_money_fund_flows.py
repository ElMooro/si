"""Money market fund flows on the Inflows and outflows page (Khalid, 2026-12-30: "In this engine you should also add inflows and
outflows in and out of the money market fund").

justhodl-money-fund-flows reads the SEC filings another engine banked, the industry's release from the ICI lane and FRED; it starts
nothing, logs no signal, and keeps the industry's own tables in the private bank."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-money-fund-flows')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2].split('SOURCES = [')[0]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) == {'api.stlouisfed.org'}
    for f in ('mf_read.py', 'mf_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in code.lower(), word


def test_the_industrys_tables_stay_private():
    assert '"money-fund-flows-bank/v1/"' in text(SRC, 'source', 'lambda_function.py')        # outside data/
    lane = text('aws', 'ops', 'checks', 'ici_money_funds.py')
    assert 'KEY = "justhodl-dashboard-live", "money-fund-flows-bank/v1/ici.json.gz"' in lane and 'write_text' not in lane
    assert 'aws/ops/checks/ici_money_funds.py' in text('.github', 'workflows', 'ici-flows-lane.yml')


def test_the_kept_copy_only_grows():
    spec = importlib.util.spec_from_file_location('ici_money_funds', os.path.join(ROOT, 'aws/ops/checks/ici_money_funds.py'))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    rel = {'m': '2027-01', 'all': {'month': 5, 'before': -2, 'ytd': 5, 'ytd_before': None}}
    a = m.merge({}, [{'d': '2026-12-23', 'total': 1}], rel, {'2025': {'flow': 3}})
    b = m.merge(a, [{'d': '2026-12-30', 'total': 2}], {**rel, 'm': '2026-12', 'all': {'month': -1, 'before': 9, 'ytd': 0, 'ytd_before': 0}}, None, {'2025': {'reinvested': 1}})
    assert [w['d'] for w in b['weeks']] == ['2026-12-23', '2026-12-30'] and b['release']['m'] == '2027-01' and b['months'] == {'2027-01': 5, '2026-12': -1, '2026-11': 9}
    assert b['new'] == {'2025': {'flow': 3}} and b['left'] == {'2025': {'reinvested': 1}}


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-money-fund-flows')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])      # once a day
