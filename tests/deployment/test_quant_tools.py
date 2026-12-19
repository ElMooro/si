"""Eight hedge fund tools (Khalid, 2026-12-19: "Test and add all 8"): 12-1 momentum, volatility targeting, GARCH, market
regimes (hidden Markov model), Hurst exponent, carry, Kalman trend, CVaR. Second batch 1.1.0 (Khalid, 2026-12-19 04:49 UTC:
"I loveeeee these mathematical formulas keep adding whatever ones that you think would improve my system"): volatility risk
premium, correlation & crash link, CUSUM breaks, credit spread trend, drawdown & Ulcer, fragility. Third batch 1.2.0 (Khalid,
2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont have. Start with the
most popular ones"): calendar effects, VIX term structure, SKEW, risk appetite, CAPE / excess CAPE yield, Fed net liquidity
(data/quant-tools/timing.json, free inputs: FRED, Cboe's SKEW file, Shiller's monthly data, the Fed's FOMC calendar).

justhodl-quant-tools reads banks the system already keeps (risk engine, asset performance, carry trade cache) and FRED,
starts nothing and logs no signal. The chart panes (jh-chart-quant.js) read data/quant-tools/regime.json and carry.json."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-quant-tools')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '20 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-quant-tools', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'site.financialmodelingprep.com', 'financialmodelingprep.com',
                     'justhodl-data-proxy.raafouis.workers.dev'}, hosts   # FMP: the 41 stocks of the absorption ratio (1.1.0); the site's resolver: the warehouse copy of the CCC spread (Dec 19)
    for name in ('qt_math.py', 'qt_build.py', 'qt_records.py', 'qt_universe.py', 'qt_more.py', 'qt_build_more.py', 'qt_timing.py'):
        pure = text('aws', 'lambdas', 'justhodl-quant-tools', 'source', name)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'import random', 'numpy'):
            assert word not in pure, (name, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    # the banks it reads stay private: only data/quant-tools* is written
    writes = set(re.findall(r'"(data/quant-tools[^"]*)"', src))
    assert writes == {'data/quant-tools.json', 'data/quant-tools/history.json', 'data/quant-tools/regime.json',
                      'data/quant-tools/carry.json', 'data/quant-tools/_state.json', 'data/quant-tools/market.json',
                      'data/quant-tools/spx.json', 'data/quant-tools/timing.json'}, writes
    # third batch: the outside files it reads are named in qt_universe (free, public, no key)
    uni = text('aws', 'lambdas', 'justhodl-quant-tools', 'source', 'qt_universe.py')
    assert set(re.findall(r'https?://([^/"\'?]+)', uni)) == {'cdn.cboe.com', 'raw.githubusercontent.com', 'www.federalreserve.gov'}
    assert '"quant-tools-bank/v1/%s.json.gz"' in src   # the 41 stocks' closes stay in a private bank (not under data/)


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-quant-tools', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-quant-tools')
