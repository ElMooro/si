"""Smart money market reads (Khalid, 2026-12-16: "Smart money footprints need heatmaps to help digest all this data
easily also focus on what kind of info this data would help us for ex: risk on, risk off. Panic, capitulation, extreme
fear. Extreme bullish, extreme bearish, caution ... to help guide us not only in the present but also in the future").

justhodl-smart-money-reads tests each read since 1996 against the weeks after, from free histories already used in
the system. It starts nothing and asks no paid provider and no AI."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-smart-money-reads')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, 'aws', 'shared'))
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300, env=env)
    assert run.returncode == 0 and '9 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_free_sources_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-smart-money-reads', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-smart-money-reads', 'source', 'smr_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'query1.finance.yahoo.com', 'justhodl-data-proxy.raafouis.workers.dev'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('anthropic', 'openai', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'wsts'):
        assert word not in src.lower(), word


def test_schedule_after_heat_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-smart-money-reads', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-smart-money-reads')
    heat = json.loads(text('aws', 'lambdas', 'justhodl-smart-money-heat', 'config.json'))['eventbridge_scheduler']['cron']
    minute = lambda c: int(c.split('(')[1].split()[1]) * 60 + int(c.split('(')[1].split()[0])      # noqa: E731
    assert minute(heat) < minute(sch['cron'])


def test_every_read_he_named_and_sp500_first():
    pure = text('aws', 'lambdas', 'justhodl-smart-money-reads', 'source', 'smr_build.py')
    for name in ('"Risk on"', '"Risk off"', '"Panic"', '"Capitulation"', '"Extreme fear"', '"Extreme bullish"', '"Extreme bearish"', '"Caution"'):
        assert name in pure, name
    src = text('aws', 'lambdas', 'justhodl-smart-money-reads', 'source', 'lambda_function.py')
    assert src.index('("S&P 500", "^GSPC"') < src.index('("Nasdaq", "^IXIC"')
