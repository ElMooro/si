"""The crisis alarm (Khalid, 2027-01-02: "sofr repo rate starting to spike overnight is your final straw to flash red crisis and to suggest to go all
inncash immediately"): its rules hold, it runs by itself after the Copp switch, it uses that switch's own arithmetic, and it only ever speaks."""
import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
AT = ('aws', 'lambdas', 'justhodl-crisis-alarm')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_rules():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *AT, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and run.stdout.count('ok test_') == 6, run.stdout[-600:] + run.stderr[-600:]


def test_daily_schedule_and_manifest_agree():
    cfg = json.loads(text(*AT, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256 and sch['cron'] == 'cron(25 13 * * ? *)'
    row = next(x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name'])
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:justhodl-crisis-alarm')


def test_it_only_speaks_and_leaves_the_buy_switch_alone():
    src = ''.join(text(*AT, 'source', x) for x in os.listdir(os.path.join(ROOT, *AT, 'source')) if x.endswith('.py'))
    for word in ('.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'place_order', 'alpaca', 'telegram', 'financialmodelingprep', 'def copp('):
        assert word not in src.lower(), word
    writes = [x for x in src.splitlines() if 'put(' in x or 'Key=key' in x]
    assert 'import copp_gate' in src and not any('copp-gate' in x for x in writes)
