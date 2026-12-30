"""Market cycle (Khalid, 2026-12-30: "Another one called market cycle that tracks the length of asset classes bull and bear markets
and how many days or month they still have in that cycle also it tracks their turning points")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-market-cycle')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'api.stlouisfed.org', 'query1.finance.yahoo.com', 'financialmodelingprep.com', 'justhodl-data-proxy.raafouis.workers.dev'}
    for f in ('mc_core.py', 'mc_build.py', 'mc_catalog.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai'):
        assert word not in code.lower(), word


def test_closes_stay_private():
    code = text(SRC, 'source', 'lambda_function.py')
    assert 'BANK = "market-cycle-bank/v1/"' in code and 'public=False' in code


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-market-cycle')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])                # once a day


def test_page_icon_and_go_command_are_wired():
    page = text('market-cycle.html')
    assert 'data-jh-own-order="1"' in page and '/jh-market-cycle.js' in page and 'content="justhodl-market-cycle"' in page
    for f in ('jh-tool-cats.js', os.path.join('desktop', 'src', 'shared', 'toolcats.js')):
        assert '"t-cycle"' in text(f)
    go = text('jh-chart-bbgo.js')
    assert 'id: "MCYC"' in go and 'id: "MCTP"' in go and '/market-cycle.html' in text('desktop', 'registry.json')
