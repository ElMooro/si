"""The live scorecard (Khalid, 2026-12-21 22:02 UTC: "Build all three", the second: "log every pick and final decision from today
against the S&P 500, so you see what works on real calls and not only in history tests").

justhodl-live-scorecard reads the engines' own documents, writes a day's calls once to a private log and grades them from the next
close. It starts nothing, sends nothing, and never rewrites a logged call."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-live-scorecard')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def src(name):
    return text('aws', 'lambdas', 'justhodl-live-scorecard', 'source', name)


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '21 tests passed of 21' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_modules_known_hosts_and_own_writes():
    main = src('lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?%;) ]+)', main))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'financialmodelingprep.com', 'site.financialmodelingprep.com',
                     'query1.finance.yahoo.com', 'finance.yahoo.com', 'polygon.io', 'justhodl.ai'}, hosts
    for mod in ('ls_core.py', 'ls_sources.py', 'ls_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'import random', 'open('):
            assert word not in src(mod), (mod, word)
    low = main.lower()
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal', 'delete_object'):
        assert word not in low, word
    assert set(re.findall(r'"(data/live-scorecard[^"]*)"', main)) == {'data/live-scorecard.json', 'data/live-scorecard/calls.json'}


def test_the_log_is_write_once_private_and_chained():
    main = src('lambda_function.py')
    body = main[main.index('def write_part('):main.index('# -', main.index('def write_part('))]
    assert 'IfNoneMatch="*"' in body and main.count('LOG + ') == 1, 'one way to write a log part, and it refuses an existing key'
    assert 'BANK = "live-scorecard-bank/"' in main and '"prev_sha"' in main
    assert '.json.gz' in body, 'the bucket hands out *.json to anyone; the log is .gz and stays private'


def test_the_rules_were_fixed_before_the_first_call():
    core = src('ls_core.py')
    assert 'WINDOWS = (7, 30, 91, 182, 365)' in core and 'MIN_SESSIONS = 126' in core
    assert 'return BILLS if k == "SPY" else "SPY"' in core and 'BILLS = "^BILLS"' in core   # "BILL" is a listed stock


def test_every_list_the_other_engines_publish_is_read():
    s = src('ls_sources.py')
    for doc in ('data/decision-desk.json', 'data/regime-verdict.json', 'data/buy-check.json', 'data/buy-check/screener.json', 'data/combined-score.json',
                'data/pick-models.json', 'data/pick-models/stocks.json', 'data/opportunity-finder/signals.json', 'data/theme-heat.json', 'data/sell-signals.json',
                'data/asset-picker/ideas.json', 'data/regime-board/picks.json', 'data/portfolio-builder.json', 'data/best-trades.json'):
        assert '"%s"' % doc in s, doc


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-live-scorecard', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-live-scorecard')


def test_the_grading_loop_dates_each_signal():
    g = text('aws', 'shared', 'grade_ledger.py')
    assert '"first": days[0] if days else None' in g and '"weeks": len(weeks)' in g
