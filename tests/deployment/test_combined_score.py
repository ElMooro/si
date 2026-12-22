"""Combined score, trend-fund replica, earnings drift and signal alerts (Khalid, 2026-12-19 14:02 UTC: "Build all six").

justhodl-combined-score reads the system's private price banks, the carry cache, FRED, FMP earnings history and JustHodl's own
published tool documents. It starts nothing; the only thing it sends is the notice e-mail (the SNS topic the morning
freshness notice uses), and only when a tested signal flipped."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-combined-score')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '13 tests passed of 13' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_modules_and_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-combined-score', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'site.financialmodelingprep.com', 'financialmodelingprep.com',
                     'justhodl.ai'}, hosts
    for name in ('cs_core.py', 'cs_assets.py', 'cs_stocks.py', 'cs_cta.py', 'cs_trend.py', 'cs_pead.py', 'cs_alerts.py', 'cs_universe.py'):
        pure = text('aws', 'lambdas', 'justhodl-combined-score', 'source', name)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'datetime.now', 'import random'):
            assert word not in pure, (name, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    # the only outside send: one SNS publish to the notice topic
    assert src.count('.publish(') == 1 and 'justhodl-fleet-alerts' in src
    writes = set(re.findall(r'"(data/[^"]*)"', src))
    allowed = {'data/combined-score.json', 'data/combined-score/history.json', 'data/combined-score/trend.json',
               'data/combined-score/earnings.json', 'data/combined-score/stocks.json', 'data/signal-alerts.json',
               'data/combined-score/_state.json', 'data/carry-trade/_cache.json.gz', 'data/quant-tools/market.json',
               'data/quant-tools/timing.json', 'data/quant-tools/regime.json', 'data/quant-tools.json',
               'data/beta-leaders/series.json', 'data/pick-models/stocks.json', 'data/pick-models/s/%s.json'}
    assert writes <= allowed, writes - allowed
    for bank in ('RISK_BANK', 'AP_BANK', 'PM_BANK', 'CARRY_CACHE'):
        assert 'put_json(client, %s' % bank not in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-combined-score', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-combined-score')
