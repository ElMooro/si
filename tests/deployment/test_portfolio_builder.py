"""Portfolio builder (Khalid, 2026-12-17 05:20 UTC: "I like the picking stocks and etfs and building portfolio ones so
build them ... Im more focused on biggest gains smallest risk in all asset classes").

justhodl-portfolio-builder writes data/portfolio-builder.json: Black-Litterman and hierarchical risk parity portfolios
across stock, bond, credit, gold, commodity, bitcoin and cash funds with caps, a beta limit and an index hedge, a
monthly walk-forward backtest since 1996 against the S&P 500 and a 60/40, rebalancing rules and a record of what made
or lost money. It reads Financial Modeling Prep, FRED and the risk engine's private price bank, starts nothing and
logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
NAME = 'justhodl-portfolio-builder'
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', NAME)


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True,
                         text=True, timeout=600)
    assert run.returncode == 0 and ' 0 failed' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_fmp_and_fred():
    src = text('aws', 'lambdas', NAME, 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org',
                     'fred.stlouisfed.org'}, hosts
    for f in ('pb_build.py', 'pb_math.py', 'pb_universe.py'):
        pure = text('aws', 'lambdas', NAME, 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'import numpy', 'import scipy'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'chain_guard.begin(event, context)' in src
    assert set(re.findall(r'(?<!def )put_json\(client, (\w+)', src)) == {'DOC', 'STATE', 'k'}
    bank = re.search(r'\nBANK = "([^"]+)"', src).group(1)
    assert not bank.startswith('data/') and bank.endswith('/')


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', NAME, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12'
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:' + NAME)
