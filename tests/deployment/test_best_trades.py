"""Best trades (Khalid, 2026-12-21 22:02 UTC: "Build all three", idea 1: "only methods that held up after 2010 get to pick ...
Each pick shows why, its risk against reward and when to sell").

justhodl-best-trades reads other engines' documents and the private price banks, writes its own documents only, starts nothing.
Its rule is the one the study of 2026-12-21 found best on 1996-2010."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-best-trades')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def core():
    spec = importlib.util.spec_from_file_location('bt_core_for_test', os.path.join(ENGINE, 'source', 'bt_core.py'))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '12 tests passed of 12' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-best-trades', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?%]+)', src))
    assert hosts <= {'justhodl-data-proxy.raafouis.workers.dev', 'api.stlouisfed.org', 'fred.stlouisfed.org', 'justhodl.ai', 'site.financialmodelingprep.com'}, hosts
    for name in ('bt_core.py', 'bt_build.py'):
        pure = text('aws', 'lambdas', 'justhodl-best-trades', 'source', name)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'import random', 'numpy', 'datetime'):
            assert word not in pure, (name, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    writes = set(re.findall(r'"(data/best-trades[^"]*)"', src))
    assert writes == {'data/best-trades.json', 'data/best-trades/history.json', 'data/best-trades/picks/%s.json',
                      'data/best-trades/picks/index.json', 'data/best-trades/_state.json'}, writes
    assert set(re.findall(r'put_json\(client, (\w+)', src)) - {'key'} == {'DOC', 'HIST', 'PICKS', 'INDEX', 'STATE'}     # the banks are only read


def test_the_rule_is_the_one_the_early_years_chose():
    C = core()
    st = json.loads(text('docs', 'audit', '2026-12-21', 'best-trades-study.json'))
    assert C.TRAIN_END == '2010-12' and C.TEST_FROM == '2011-01' and C.COST == 0.001 and C.RISK_OFF == -0.1
    assert st['rule'] == C.RULE and len(st['grid']) == len(C.RULES)
    best = max(st['grid'], key=lambda g: g['early']['sharpe'])
    assert all(best[k] == C.RULE[k] for k in C.RULE)
    assert all(m['may_pick'] for m in st['methods']) and [m['id'] for m in st['methods']] == C.LISTS
    # the honest part: from 2011 on no rule beat the S&P 500's return for its risk
    assert st['grid_beat_spx_per_risk_late'] == 0 and st['beats_spx']['per_risk'] is False


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-best-trades', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-best-trades')
