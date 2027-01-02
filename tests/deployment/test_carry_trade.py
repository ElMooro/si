"""Worldwide carry trade engine (Khalid, 2026-12-16: "Creat an engine and a page and a heatmap that tracks carry trade
world wide and also it should track carry trade fueling liquidity into global markets or unwinding sucking liquidity
outnof global markets. Pay close attention to factors that lead to unwind of carry trade").

justhodl-carry-trade reads free FX, rates, positioning and stress histories, tests its unwind gauge on 1996-2010 and
checks it on 2011 onward. It starts nothing and asks no paid provider and no AI."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-carry-trade')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, 'aws', 'shared'))
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300, env=env)
    assert run.returncode == 0 and ' tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_free_sources_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-carry-trade', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-carry-trade', 'source', 'ct_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'query1.finance.yahoo.com', 'justhodl-data-proxy.raafouis.workers.dev'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('anthropic', 'openai', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'wsts'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-carry-trade', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-carry-trade')


def test_sp500_first_and_weights_from_training_years_only():
    src = text('aws', 'lambdas', 'justhodl-carry-trade', 'source', 'lambda_function.py')
    assert src.index('("S&P 500", "^GSPC")') < src.index('("Nikkei 225"')
    pure = text('aws', 'lambdas', 'justhodl-carry-trade', 'source', 'ct_build.py')
    assert 'lifts_train, base_train = trigger_lifts(cal, ranks, yen, FIRST_TEST, SPLIT' in pure
    assert 'weights = fit_weights(lifts_train)' in pure
