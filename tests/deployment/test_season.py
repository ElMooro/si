"""Season (Khalid, 2026-12-30 17:17 UTC: "another engine and page called season which tracks stocks and etfs seasonality and how much they
pump or dump during that season"): calendar months of every stock over $1B and every plain fund, judged on both halves of their record."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-season')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and re.search(r'ok \d+ tests', run.stdout), run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_only_fmp_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-season', 'source', 'lambda_function.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) <= {'https://financialmodelingprep.com', 'https://site.financialmodelingprep.com'}
    for name in ('sn_core.py', 'sn_build.py'):
        pure = text('aws', 'lambdas', 'justhodl-season', 'source', name)
        for word in ('urllib', 'boto3', 'os.environ', 'random', 'datetime.now'):
            assert word not in pure, (name, word)
    for word in ('.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'sharadar'):
        assert word not in src.lower(), word


def test_the_record_prints_no_name_of_the_licensed_bank():
    src = text('scripts', 'season', 'record.py')
    assert src.count('put_object') == 1 and 'data/season/record.json' in src
    assert 'names[' not in src and 'fn[' not in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-season', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-season')


def test_page_icon_and_go_command_are_wired():
    page = text('season.html')
    assert 'data-jh-own-order="1"' in page and '/jh-season.js' in page and 'content="justhodl-season"' in page
    a, b = text('jh-tool-cats.js'), text('desktop', 'src', 'shared', 'toolcats.js')
    assert a == b and '"t-season"' in a
    assert 'id: "SEASON"' in text('jh-chart-bbgo.js') and '/season.html' in text('desktop', 'registry.json')
