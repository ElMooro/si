"""Risk on, risk off (Khalid, 2026-12-31: "Add a risk engine and page that shows risk on and risk off based on metrics of course")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-risk-on-off')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'api.stlouisfed.org', 'query1.finance.yahoo.com', 'www.financialresearch.gov', 'www.mof.go.jp', 'justhodl-data-proxy.raafouis.workers.dev'}
    for f in ('ro_core.py', 'ro_build.py', 'ro_crisis.py', 'ro_metrics.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai'):
        assert word not in code.lower(), word


def test_his_lists_are_tested_every_week_and_no_close_gets_out():
    run = subprocess.run([sys.executable, os.path.join(ROOT, 'scripts', 'risk_lists', 'tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 or "No module named 'numpy'" in run.stderr, run.stdout[-800:] + run.stderr[-800:]
    job = text('.github', 'workflows', 'risk-lists.yml')
    assert 'scripts/risk_lists/run.py' in job and 'scripts/risk_lists/tests.py' in job and "cron: '23 6 * * 6'" in job
    code = text('scripts', 'risk_lists', 'run.py')
    assert code.count('put_object') == 2 and 'PESO = "risk-on-off-bank/v1/before-CLP.json.gz"' in code and 'OUT, LISTS = "1.0.0", "data/risk-on-off/lists.json", "data/tv-watchlists.json"' in code
    for word in ('.invoke(', 'put_events', 'financialmodelingprep'):
        assert word not in code


def test_closes_stay_private():
    code = text(SRC, 'source', 'lambda_function.py')
    assert 'BANK = "risk-on-off-bank/v1/"' in code and 'public=False' in code


def test_schedule_matches_the_manifest_and_runs_before_its_readers():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = {x['name']: x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules']}
    row = rows[sch['schedule_name']]
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:justhodl-risk-on-off')

    def at(expr):
        m, h = re.match(r'cron\((\d+) (\d+) \* \* \? \*\)$', expr).groups()
        return int(h) * 60 + int(m)
    regime = json.loads(text('aws', 'lambdas', 'justhodl-regime-verdict', 'config.json'))['eventbridge_scheduler']['cron']
    beta = json.loads(text('aws', 'lambdas', 'justhodl-beta-leaders', 'config.json'))['eventbridge_scheduler']['cron']
    assert at(beta) + 10 <= at(sch['cron']) and at(sch['cron']) + 15 <= at(regime)                             # once a day, after its newest source, before Market regime


def test_page_icon_and_go_command_are_wired_and_one_call_rules():
    page = text('risk-on-off.html')
    assert 'data-jh-own-order="1"' in page and '/jh-risk-on-off.js' in page and 'content="justhodl-risk-on-off"' in page
    for f in ('jh-tool-cats.js', os.path.join('desktop', 'src', 'shared', 'toolcats.js')):
        assert '"t-onoff"' in text(f)
    go = text('jh-chart-bbgo.js')
    assert 'id: "ONOFF"' in go and 'id: "RISKON"' in go and '/risk-on-off.html' in text('desktop', 'registry.json')
    assert '"switch": "data/risk-on-off.json"' in text('aws', 'lambdas', 'justhodl-regime-verdict', 'source', 'lambda_function.py')      # Market regime takes this call
