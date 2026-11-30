"""Schedule 13D / 13G filings kept in the warehouse (Khalid, 2026-11-30: "A feed of 13D/13G stakes and insider Form 4s").

justhodl-stakes-harvest is a bank: it asks the SEC only (one gate, never above eight a second), sends the shared
contact header as a header and nowhere else, keeps no CUSIP, and starts nothing.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-stakes-harvest')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '4 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_the_sec_only_through_one_gate():
    src = text('aws', 'lambdas', 'justhodl-stakes-harvest', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-stakes-harvest', 'source', 'sk_parse.py')
    hosts = set(re.findall(r'https?://([^/"\s]+)', src))
    assert hosts == {'www.sec.gov'}, hosts
    assert 'if not url.startswith(ARCHIVE):' in src and 'with _GATE:' in src and 'rate = min(8.0, float(event.get("rate", RATE)))' in src
    agent = 'USER' + '_AGENT'
    assert src.count('edgar.' + agent) == 1 and 'headers={"User-Agent": edgar.' + agent in src        # sent as a header, nowhere else
    assert src.count('print(') == 1 and agent not in src.split('def lambda_handler')[1]
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard'):
        assert word not in src, word
    for word in ('urllib', 'boto3', 'socket', 'requests'):
        assert word not in pure, 'the reading is pure: ' + word


def test_no_cusip_is_read_or_kept():
    pure = text('aws', 'lambdas', 'justhodl-stakes-harvest', 'source', 'sk_parse.py')
    assert 'issuerCusip' not in pure and '"cusip"' not in pure.lower() and 'no_ids(' in pure
    cols = re.findall(r'COLS = \[(.*?)\]', pure, re.S)[0]
    for word in ('cusip', 'isin', 'sedol', 'figi'):
        assert word not in cols.lower(), word


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-stakes-harvest', 'config.json'))
    assert cfg['timeout'] == 900 and len(cfg['description']) <= 256
    sch = cfg['eventbridge_scheduler']
    assert sch['schedule_name'] == 'justhodl-stakes-harvest-daily' and sch['cron'] == 'cron(41 10 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-stakes-harvest')
