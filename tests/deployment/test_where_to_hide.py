"""Where to hide (Khalid, 2026-12-30: "add another engine and page called where to hide for stocks and etfs and asset classes that are
the least volatile and they dump the least during any crisis").

The licensed bank is read, and only falls, shares, ranks and states leave it; the engine starts nothing and runs once a day."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-where-to-hide')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_pure_parts_and_known_hosts():
    for f in ('wh_core.py', 'wh_kinds.py', 'wh_assets.py', 'wh_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'open('):
            assert word not in text(SRC, 'source', f), (f, word)
    code = text(SRC, 'source', 'lambda_function.py')
    for word in ('.invoke(', 'put_events', 'anthropic', 'openai', 'log_signal'):
        assert word not in code.lower(), word
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'financialmodelingprep.com', 'justhodl-data-proxy.raafouis.workers.dev'}
    assert 'import jh_pass' in code


def test_no_licensed_price_is_published_or_printed():
    build, engine, script = text(SRC, 'source', 'wh_build.py'), text(SRC, 'source', 'lambda_function.py'), text('scripts', 'where_to_hide_record.py')
    for cols in re.findall(r'^(?:KEEP|COLS) = \((.*?)\)$', build, re.M | re.S):
        assert not {'px', 'close', 'price', 'volume', 'usd'} & set(re.findall(r'"(\w+)"', cols))
    assert re.findall(r'"(data/where-to-hide[^"]*)"', engine) == ['data/where-to-hide.json', 'data/where-to-hide/all.json', 'data/where-to-hide/history.json']
    assert 'public=False' in engine and 'dict(meta, names=pack, long=long), False)' in script and 'record, True)' in script
    assert not re.search(r'log\([^\n]*(pack\[|broke|best)', script)


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-where-to-hide')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])      # once a day
    assert "cron: '40 11 3 * *'" in text('.github', 'workflows', 'where-to-hide-record.yml')
