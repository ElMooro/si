"""The famous investors engine (Khalid, 2026-12-24: "build an engine that would pick stocks and etfs and different assets classes and
allocations based on different famous investors style ... make sure the engine explained why these stocks and etfs were picked").

justhodl-investor-styles reads the warehouse and FRED, starts nothing and logs no signal.  The licensed bank is read by the test
script alone, and the test writes aggregates only."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-investor-styles')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def sources():
    return sorted(f for f in os.listdir(os.path.join(ROOT, SRC, 'source')) if f.endswith('.py'))


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_pure_parts_and_known_hosts():
    for f in sources():
        code = text(SRC, 'source', f)
        if f not in ('lambda_function.py', 'is_lines.py'):
            for word in ('urllib', 'boto3', 'os.environ', 'requests', 'open('):
                assert word not in code, (f, word)
        for word in ('.invoke(', 'put_events', 'anthropic', 'openai', 'log_signal'):
            assert word not in code.lower(), (f, word)
        assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'api.stlouisfed.org'}, f


def test_the_licensed_bank_never_reaches_the_live_engine():
    for f in sources():
        code = text(SRC, 'source', f)
        assert 'sharadar-bank' not in code and 'px-' not in code, f
    engine = text(SRC, 'source', 'lambda_function.py')
    assert '"investor-styles-bank/v1/"' in engine                       # the books: outside data/, private
    assert re.findall(r'"(data/investor-styles[^"]*)"', engine) == ['data/investor-styles.json', 'data/investor-styles/trades.json', 'data/investor-styles/record.json']


def test_a_day_is_written_once():
    engine = text(SRC, 'source', 'lambda_function.py')
    assert 'kw["IfNoneMatch"] = "*"' in engine and 'ledger/%s.json" % day, x, public=False, once=True' in engine


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-investor-styles')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])      # once a day
