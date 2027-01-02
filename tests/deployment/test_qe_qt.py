"""QE and QT (Khalid, 2027-01-02: "I want you to build an engine and page that tracks only QE and QT"): its rules hold, it runs by itself once a day,
it only ever speaks, and no engine takes it as a reason to buy."""
import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
AT = ('aws', 'lambdas', 'justhodl-qe-qt')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_rules():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *AT, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and run.stdout.count('ok test_') == 8, run.stdout[-600:] + run.stderr[-900:]


def test_daily_schedule_and_manifest_agree():
    cfg = json.loads(text(*AT, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256 and sch['cron'] == 'cron(10 14 * * ? *)'
    row = next(x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name'])
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:justhodl-qe-qt')


def test_it_only_speaks():
    src = ''.join(text(*AT, 'source', x) for x in os.listdir(os.path.join(ROOT, *AT, 'source')) if x.endswith('.py'))
    for word in ('.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'place_order', 'alpaca', 'telegram', 'financialmodelingprep', 'copp-gate', 'crisis-alarm.json'):
        assert word not in src.lower(), word
    assert src.count('s3.put_object(') == 1 and 'qe-qt-bank/v1/' in src and 'private=True' in src
    gate = text('aws', 'shared', 'copp_gate.py')
    assert 'qe-qt' not in gate, 'the buy switch never listens to QE'
