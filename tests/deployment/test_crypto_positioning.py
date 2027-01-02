"""Crypto positioning engine (Khalid, 2026-12-17: "give me best crypto plan to improve crypto data in my system exponentially").

justhodl-crypto-positioning reads only free public sources: Binance's public futures archive (open interest, long/short, taker flow,
premium index, funding, daily since 2020), Binance spot klines, Upbit (Korea premium since 2017), Coinbase (Coinbase premium),
FMP/FRED for the won rate, and the Coin Metrics bank already in the system (CC BY-NC, credited). It starts nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-crypto-positioning')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    out = run.stdout + run.stderr
    assert run.returncode == 0 and re.search(r'Ran \d+ tests', out) and '\nOK' in out, out[-800:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-crypto-positioning', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-crypto-positioning', 'source', 'cpos_build.py')
    hosts = set(re.findall(r'https?://([^/"\'{?]+)', src))
    assert hosts <= {'data.binance.vision', 's3-ap-northeast-1.amazonaws.com', 'api.upbit.com', 'api.exchange.coinbase.com',
                     'data-api.binance.vision', 'financialmodelingprep.com', 'fred.stlouisfed.org'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'CC BY-NC' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-crypto-positioning', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-crypto-positioning')


def test_page_go_and_desktop_menu():
    import json as _j
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    html = open(os.path.join(root, 'crypto-positioning.html'), encoding='utf-8').read()
    assert 'jh-crypto-positioning.js?v=' in html and 'data-jh-no-design' in html
    js = open(os.path.join(root, 'jh-crypto-positioning.js'), encoding='utf-8').read()
    assert '/data/crypto-positioning.json' in js and 'Bitcoin first' in js
    reg = _j.load(open(os.path.join(root, 'desktop', 'registry.json'), encoding='utf-8'))
    found = [i for sec in reg.get('sections', []) for i in sec.get('items', []) if i.startswith('page:/crypto-positioning.html|')]
    assert found
    assert '/crypto-positioning.html' in open(os.path.join(root, 'jh-chart-bbgo.js'), encoding='utf-8').read()
