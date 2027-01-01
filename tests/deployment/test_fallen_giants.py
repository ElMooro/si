"""Fallen giants (Khalid, 2027-01-01 20:42 UTC: "Build an engine and page that tracks the biggest names in sp500 with the biggest declines")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = ('aws', 'lambdas', 'justhodl-fallen-giants', 'source')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *SRC[:3], 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 9 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_rules_are_pure_and_shared_with_the_long_test():
    for part in ('fg_core.py', 'fg_build.py', 'fg_orders.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now', 'time.time'):
            assert word not in text(*SRC, part), (part, word)
    assert 'import fg_core as C' in text('scripts', 'fallen_giants', 'record.py')                # one set of rules for the page and its test


def test_it_starts_nothing_and_keeps_closes_and_keys_private():
    src = text(*SRC, 'lambda_function.py')
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'log_signal', 'place_order'):
        assert word not in src.lower(), word
    assert 'BANK = "data/fallen-giants.json", "data/fallen-giants/t/%s.json", "fallen-giants-bank/v1/"' in src and src.count('put(BANK') == 2 and src.count(', True, True)') == 2
    record = text('scripts', 'fallen_giants', 'record.py')
    assert 'put_object' in record and record.count('put_object') == 1 and 'data/fallen-giants/record.json' in record
    for year in ('"1998"', '"2008"', '"2019"'):                                                   # Khalid: "always they must have sustained 1998 crisis, 2008, 2019 crisis"
        assert year in record


def test_schedule_and_record_workflow():
    cfg = json.loads(text(*SRC[:3], 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-fallen-giants')
    flow = text('.github', 'workflows', 'fallen-giants-record.yml')
    assert flow.count('cron:') == 1 and 'scripts/fallen_giants/record.py' in flow and 'contents: read' in flow


def test_page_icon_and_go_commands_are_wired():
    page = text('fallen-giants.html')
    assert 'content="justhodl-fallen-giants"' in page and '/jh-fallen-giants.js' in page and '/data/fallen-giants/record.json' in text('jh-fallen-giants.js')
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js') and '"t-fallen"' in text('jh-tool-cats.js')
    go = text('jh-chart-bbgo.js')
    assert all('id: "%s"' % x in go for x in ('FALLEN', 'FALLSQ', 'FALLDB', 'FALLMA', 'FALLTST')) and '/fallen-giants.html' in text('desktop', 'registry.json')
    assert not re.search(r'fallen-giants\.html": \["ok"', text('jh-post-x-rules.js'))              # Yahoo and FMP figures stay off public pictures
