"""Altcoins against Bitcoin and the crypto venues (Khalid, 2026-12-22: "Look at where altvsbtc.com gets their crypto data from and lets get
our crypto data from the same source and i should have all the crypto data in my system that altvsbtc.com have").

justhodl-alts-vs-btc ranks coins from CoinMarketCap's daily listings (free key already in the system) and Coin Metrics before that;
justhodl-crypto-venues asks eleven exchanges' public market data. Neither reads altvsbtc.com, starts anything or logs a signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINES = {'justhodl-alts-vs-btc': 'avb_build.py', 'justhodl-crypto-venues': 'cv_build.py'}
HOSTS = {'justhodl-alts-vs-btc': {'pro-api.coinmarketcap.com', 'api.stlouisfed.org', 'financialmodelingprep.com', 'api.blockchain.info', 'justhodl.ai'},
         'justhodl-crypto-venues': {'www.okx.com', 'api.gateio.ws', 'contract.mexc.com', 'api.bitget.com', 'data-api.binance.vision', 'data.binance.vision',
                                    'api.exchange.coinbase.com', 'api.kraken.com', 'futures.kraken.com', 'www.bitstamp.net', 'api-pub.bitfinex.com', 'api.mexc.com',
                                    'api.kucoin.com', 'api-futures.kucoin.com', 'api.hyperliquid.xyz', 'justhodl.ai'}}


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    for e in ENGINES:
        run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', e, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
        out = run.stdout + run.stderr
        assert run.returncode == 0 and re.search(r'Ran \d+ tests', out) and '\nOK' in out, out[-800:]


def test_they_ask_only_the_sources_themselves():
    for e, pure in ENGINES.items():
        src, p = text('aws', 'lambdas', e, 'source', 'lambda_function.py'), text('aws', 'lambdas', e, 'source', pure)
        code = src.split('"""', 2)[2]
        hosts = set(re.findall(r'https?://([^/"\'{?%]+)', code))
        assert hosts <= HOSTS[e], hosts - HOSTS[e]
        assert 'altvsbtc.com' not in code and 'fapi.binance' not in code and 'bybit.com' not in code   # not their copy, and no closed doors
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in p, word
        for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
            assert word not in code.lower(), word


def test_coinmarketcap_credits_are_guarded():
    src = text('aws', 'lambdas', 'justhodl-alts-vs-btc', 'source', 'lambda_function.py')
    assert 'KEEP_CREDITS, PER_DAY = 3000, 1000' in src and 'credits_left' in src
    assert 'alts-vs-btc-bank/v1/' in src                      # the raw listings stay private


def test_schedules_match_the_manifest():
    man = json.loads(text('config', 'schedule-manifest.json'))
    for e in ENGINES:
        cfg = json.loads(text('aws', 'lambdas', e, 'config.json'))
        sch = cfg['eventbridge_scheduler']
        assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
        rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
        assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
        assert rows[0]['targets'][0]['arn'].endswith(':function:' + e)
        assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])    # once a day


def test_series_page_go_and_menu():
    ad = text('aws', 'lambdas', 'justhodl-provider-series', 'source', 'adapters.py')
    assert 'data/warm/alts-vs-btc/series.json.gz' in ad and 'data/warm/crypto-venues/series.json.gz' in ad
    assert '/alts-vs-btc.html' in text('jh-chart-bbgo.js')
    reg = json.loads(text('desktop', 'registry.json'))
    assert sum(1 for s in reg['sections'] for i in s.get('items', []) if i.startswith('page:/alts-vs-btc.html|')) == 2
