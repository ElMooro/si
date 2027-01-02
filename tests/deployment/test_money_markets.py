"""Money markets (Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and phone app"): it starts
by itself every evening on the system's own clock, and GitHub's late timer is only the spare."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = ('aws', 'lambdas', 'justhodl-money-markets', 'source')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *SRC[:3], 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and run.stdout.count('ok test_') == 5, run.stdout[-600:] + run.stderr[-600:]


def test_daily_schedule_and_manifest_agree():
    cfg = json.loads(text(*SRC[:3], 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256 and sch['cron'] == 'cron(50 23 * * ? *)'
    row = next(x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name'])
    assert row['expr'] == sch['cron'] and row['state'] == 'ENABLED' and row['targets'][0]['arn'].endswith(':function:justhodl-money-markets')


def test_github_is_only_the_spare():
    flow = text('.github', 'workflows', 'money-markets.yml')
    assert re.findall(r"cron: '([^']+)'", flow) == ['35 3 * * *'] and "mk_run.py ${{ github.event_name == 'schedule' && 'spare' || '' }}" in flow


def test_it_starts_nothing_and_opens_only_the_pinned_numpy():
    src = ''.join(text(*SRC, x) for x in os.listdir(os.path.join(ROOT, *SRC)) if x.endswith('.py'))
    for word in ('.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'place_order', 'financialmodelingprep'):
        assert word not in src.lower(), word
    wheel = text(*SRC, 'lambda_function.py')
    assert cfg_arch() == ['arm64'] and 'cp312' in wheel and 'aarch64' in wheel and re.search(r'SHA = "[0-9a-f]{64}"', wheel)
    assert 'money-markets-bank' not in text('money-markets.html') + text('jh-money-markets.js')


def cfg_arch():
    return json.loads(text(*SRC[:3], 'config.json'))['architectures']
