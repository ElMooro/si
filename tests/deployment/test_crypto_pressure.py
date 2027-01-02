"""Crypto buy and sell pressure (Khalid, 2026-12-16: "add an engine to spot different crypto buying and selling and to
measure that pressure ... which crypto is volume into and flowing out of. Which is bought most which is sold most").

justhodl-crypto-pressure reads Binance's public market data (data-api.binance.vision: daily bars with the taker buy
dollars the exchange stamps on every trade) and CoinMarketCap names. It starts nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-crypto-pressure')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'1[2-9] tests passed', run.stdout), run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-crypto-pressure', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-crypto-pressure', 'source', 'cp_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'data-api.binance.vision', 'developers.binance.com', 'pro-api.coinmarketcap.com', 'coinmarketcap.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-crypto-pressure', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-crypto-pressure')


def test_page_go_and_desktop():
    html = text('crypto-pressure.html')
    assert 'jh-crypto-pressure.js?v=' in html and 'data-jh-no-design' in html
    reg = json.loads(text('desktop', 'registry.json'))
    for sid in ('heatmaps', 'crypto'):
        sec = [s for s in reg['sections'] if s['id'] == sid][0]
        assert any(i.startswith('page:/crypto-pressure.html|') for i in sec['items']), sid
    assert '/crypto-pressure.html' in text('jh-chart-bbgo.js')
