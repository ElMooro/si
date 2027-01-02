"""High beta running while leaders go sideways (Khalid, 2026-12-18: "Build me another indicator that measure betas
running while leaders going sideways. Test it against history for accuracy.").

justhodl-beta-leaders reads daily closes through the site's data proxy (Yahoo direct as a fallback), keeps its own
private bank of last good closes, starts nothing and logs no signal. The chart pane (jh-chart-betalead.js) reads
data/beta-leaders/series.json."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-beta-leaders')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests_groups.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '10 group tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-beta-leaders', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-beta-leaders', 'source', 'bl_build.py') + text('aws', 'lambdas', 'justhodl-beta-leaders', 'source', 'bg_build.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'justhodl-data-proxy.raafouis.workers.dev', 'query1.finance.yahoo.com', 'justhodl.ai', 'www.invesco.com',
                     'site.financialmodelingprep.com', 'financialmodelingprep.com', 'coinmetrics.io', 'fred.stlouisfed.org',
                     'api.stlouisfed.org', 'pro-api.coinmarketcap.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    # the bank of raw closes stays private: never a .json key
    assert 'BANK = "beta-leaders-bank/v1/closes.json.gz"' in src and 'BANK2 = "beta-leaders-bank/v2/"' in src
    assert 'put_gz(client, pxkey(t)' in src and 'def pxkey(t):\n    return BANK2 + "px/"' in src


def test_rule_was_fixed_before_the_test_years():
    spec = importlib.util.spec_from_file_location('bl_build_for_test', os.path.join(ENGINE, 'source', 'bl_build.py'))
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    assert B.RULE['window'] == 21 and B.RULE['pct'] == 80 and B.RULE['strong'] == 90
    assert B.RULE['sideways'] == 3.0 and B.RULE['gap'] == 21
    assert B.RULE['train_end'] == '2010-12-31' and B.SPLICE == '2012-05-31' and B.LEADER == '^GSPC' and B.FUND == 'SPHB'
    assert len(B.BASKET) == 62 and len(set(B.BASKET)) == 62


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-beta-leaders', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-beta-leaders')
