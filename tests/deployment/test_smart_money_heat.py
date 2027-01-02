"""Smart money heat maps on the ETF holdings desk (Khalid, 2026-12-16: "From the etf holding desk i want the stock and
etf concentration which are hold by most managers. Include money market and bonds and crypto and commodities and
metals. Inflows between money market, bonds and stocks ... risk on or risk off ... All of the above should be in
heatmaps for easy data processing").

justhodl-smart-money-heat reads documents already in the system and the Fed's Z.1 on FRED. It starts nothing."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-smart-money-heat')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '9 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_fred():
    src = text('aws', 'lambdas', 'justhodl-smart-money-heat', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-smart-money-heat', 'source', 'smh_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'api.stlouisfed.org', 'fred.stlouisfed.org'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns'):
        assert word not in src.lower(), word


def test_schedule_after_footprints_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-smart-money-heat', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-smart-money-heat')
    fp = json.loads(text('aws', 'lambdas', 'justhodl-smart-money-footprints', 'config.json'))
    fp_cron = (fp.get('eventbridge_scheduler') or {}).get('cron') or 'cron(50 22 * * ? *)'
    minute = lambda c: int(c.split('(')[1].split()[1]) * 60 + int(c.split('(')[1].split()[0])      # noqa: E731
    assert minute(fp_cron) + 30 <= minute(sch['cron'])


def test_money_market_bonds_stocks_crypto_metals_commodities_and_sp500_first():
    pure = text('aws', 'lambdas', 'justhodl-smart-money-heat', 'source', 'smh_build.py')
    assert 'GROUPS = ["Stocks", "Bonds", "Money market", "Crypto", "Gold and metals", "Commodities"' in pure
    assert 'first = 0 if b == "S&P 500 funds"' in pure
