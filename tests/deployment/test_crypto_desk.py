"""The crypto desk (Khalid, 2026-12-31: "The next big gap i think my system need coverage on is crypto tool"): five engines a day on data already in the
system and on open pages, their schedules, their tests and the coin bank they share."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINES = ('justhodl-crypto-strategies', 'justhodl-crypto-markets', 'justhodl-bitcoin-onchain', 'justhodl-crypto-radar', 'justhodl-crypto-desk')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    for e in ENGINES:
        run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', e, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
        assert run.returncode == 0, e + run.stdout[-600:] + run.stderr[-600:]


def test_schedules_match_the_manifest():
    man = json.loads(text('config', 'schedule-manifest.json'))
    for e in ENGINES:
        cfg = json.loads(text('aws', 'lambdas', e, 'config.json'))
        sch = cfg['eventbridge_scheduler']
        assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
        rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
        assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED', e
        assert rows[0]['targets'][0]['arn'].endswith(':function:' + e)


def test_they_start_nothing_and_ask_the_paid_plan_nothing():
    for e in ENGINES:
        d = os.path.join('aws', 'lambdas', e, 'source')
        src = ''.join(text(d, f) for f in os.listdir(os.path.join(ROOT, d)) if f.endswith('.py'))
        for word in ('financialmodelingprep', '.invoke(', 'put_events', 'anthropic', 'openai'):
            assert word not in src.lower(), (e, word)


def test_private_bank_stays_private():
    for f in os.listdir(ROOT):
        if re.match(r'(jh-)?crypto-.*\.(js|html)$', f):
            assert 'crypto-lab-bank' not in text(f), f
