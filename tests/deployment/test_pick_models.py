"""Hedge fund picking models (Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to
pick up stock and etfs and different asset classes"): residual momentum, 52-week high, industry momentum, betting against
beta, buybacks, asset growth, magic formula, quality minus junk, two stock blends, sector rotation, dual momentum, country
value + momentum, commodity value and momentum, bond carry + value + momentum. Tested on 1996-2010, judged on 2011-2026.

justhodl-pick-models reads the asset picker's private stock bank, the risk and asset performance banks and FRED, starts
nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-pick-models')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '17 tests passed of 17' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-pick-models', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'site.financialmodelingprep.com', 'financialmodelingprep.com'}, hosts
    for name in ('hf_stock.py', 'hf_test.py', 'hf_assets.py', 'hf_build.py', 'hf_sharadar.py'):
        pure = text('aws', 'lambdas', 'justhodl-pick-models', 'source', name)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'import random', 'numpy', 'datetime.now'):
            assert word not in pure, (name, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    writes = set(re.findall(r'"(data/pick-models[^"]*)"', src))
    assert writes == {'data/pick-models.json', 'data/pick-models/record.json', 'data/pick-models/stocks.json',
                      'data/pick-models/s/%s.json', 'data/pick-models/monthly-top.json', 'data/pick-models/_state.json'}, writes
    # the banks it reads stay private and are only read
    assert 'put_json(client, AP_BANK' not in src and 'put_object(Bucket=BUCKET, Key=AP_BANK' not in src
    # the licensed Sharadar bank is only read, and only aggregate records come from it (today's ranks stay on the asset picker's bank)
    assert 'put_json(client, SH_BANK' not in src and 'SH_BANK = "sharadar-bank/"' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-pick-models', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-pick-models')
