"""Hottest themes engine (Khalid, 2026-12-21: "pick the hottest theme and etf thats gaining momentum and atrraction and huge
etf inflows ... a hearmap that would rank the etfs and stocks based on that").

justhodl-theme-heat reads bars through the site's data proxy, the ETF universe files and Wikipedia page views, keeps a
private bank of last good bars, starts nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-theme-heat')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '19 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-theme-heat', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-theme-heat', 'source', 'th_build.py')
    moves = text('aws', 'lambdas', 'justhodl-theme-heat', 'source', 'th_moves.py')
    hosts = set(re.findall(r'https?://([^/"\'?%]+)', src))
    assert hosts <= {'justhodl-data-proxy.raafouis.workers.dev', 'wikimedia.org', 'justhodl.ai'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure and word not in moves, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'BANK = "theme-heat-bank/v1/bars.json.gz"' in src and 'WIKI_BANK = "theme-heat-bank/v1/wiki.json.gz"' in src


def test_rule_dates_are_fixed_before_the_judged_years():
    spec = importlib.util.spec_from_file_location('th_build_for_test', os.path.join(ENGINE, 'source', 'th_build.py'))
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    assert B.TEST_FROM == '1996-01' and B.TRAIN_END == '2010-12' and B.JUDGE_FROM == '2011-01' and B.TOP_N == 5
    assert abs(B.FLOW_WEIGHT - 1 / 3) < 1e-12 and B.WIKI_TRAIN_END == '2020-12'


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-theme-heat', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-theme-heat')
