"""Quarter-end and expiry dates (Khalid, 2026-12-24: "add a specific engine for it is end of quarter balancing anf buying and
selling and huge options expiration dates")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-flow-dates')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'api.stlouisfed.org', 'query1.finance.yahoo.com', 'mba.tuck.dartmouth.edu', 'www.sec.gov'}
    for f in ('fd_core.py', 'fd_test.py', 'fd_size.py', 'fd_french.py', 'fd_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai'):
        assert word not in code.lower(), word


def test_downloads_and_chains_stay_private():
    code = text(SRC, 'source', 'lambda_function.py')
    assert 'BANK = "flow-dates-bank/v1/"' in code and 'CHAINS = "gamma-vol-bank/chains/"' in code
    assert '@' not in re.search(r'SEC = \{[^}]*\}', code).group(0)              # no address of a person goes out with a request


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-flow-dates')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])                # once a day
