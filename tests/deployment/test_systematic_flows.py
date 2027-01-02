"""Systematic flows desk (Khalid, 2026-12-17: "I like these build all of them", for CTA trend positioning, vol-control
and risk-parity exposure, and the systematic flow calendar).

justhodl-systematic-flows models what trend-following, volatility-control and risk-parity funds hold and must trade,
and lists the dated flows ahead (options expiry, index changes, pension rebalancing, buyback blackout). Free sources
only; it starts nothing and asks no paid provider and no AI. Every dollar figure is labelled an estimate."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-systematic-flows')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, 'aws', 'shared'))
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300, env=env)
    assert run.returncode == 0 and ' tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_free_sources_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-systematic-flows', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-systematic-flows', 'source', 'sf_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'query1.finance.yahoo.com', 'justhodl-data-proxy.raafouis.workers.dev',
                     'data-api.ecb.europa.eu', 'cdn.cboe.com',
                     # Yahoo's free option chains (cookie + crumb) when Cboe's delayed chains turn Lambda away
                     'fc.yahoo.com', 'finance.yahoo.com', '%s.finance.yahoo.com', 'query2.finance.yahoo.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('anthropic', 'openai', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'wsts'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-systematic-flows', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-systematic-flows')


def test_sp500_first_and_estimates_labelled():
    pure = text('aws', 'lambdas', 'justhodl-systematic-flows', 'source', 'sf_build.py')
    assert pure.index('("SPX", "S&P 500"') < pure.index('("NDX", "Nasdaq 100"')
    src = text('aws', 'lambdas', 'justhodl-systematic-flows', 'source', 'lambda_function.py')
    assert '"assumptions"' in src and 'model estimates' in src
