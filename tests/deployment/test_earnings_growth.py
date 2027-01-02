"""S&P 500 earnings growth desk (Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500
earnings growth or flat or dump ... whatever tools hedge funds and institutional investors use to track that", then "Also add
Dxy as indicator").

justhodl-earnings-growth reads the earnings season engine's private bank (read only), two FMP list calls, FRED and Shiller's
monthly file. It starts nothing, sends nothing and writes only its own documents."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-earnings-growth')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '13 tests passed of 13' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_module_and_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-earnings-growth', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'site.financialmodelingprep.com', 'financialmodelingprep.com',
                     'raw.githubusercontent.com', 'github.com'}, hosts
    pure = text('aws', 'lambdas', 'justhodl-earnings-growth', 'source', 'eg_build.py')
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'datetime.now', 'import random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    writes = set(re.findall(r'"(data/[^"]*)"', src))
    assert writes <= {'data/earnings-growth.json', 'data/earnings-growth/history.json', 'data/earnings-growth/q.json',
                      'data/earnings-growth/_state.json', 'data/earnings-season.json', 'data/quant-tools/spx.json'}, writes
    # the bank is read, never written
    assert 'put_json(client, BANK' not in src and 'earnings-season-bank/' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-earnings-growth', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-earnings-growth')
