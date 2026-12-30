"""Ways to invest (Khalid, 2026-12-30 16:20 UTC: "i can type in CCC andnit would give me all the different etfs, stocks and ways to invest in
that ... also it ahould always scan for the best opportunities to invest in the market throughout all the different market classes")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-ways-in')
SRC = ('aws', 'lambdas', 'justhodl-ways-in', 'source')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '12 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_its_sources_starts_nothing_and_trades_nothing():
    src = text(*SRC, 'lambda_function.py')
    hosts = {h.split('/')[2] for h in re.findall(r'https://[a-z0-9.\-]+/', src)}
    assert hosts <= {'justhodl.ai', 'www.sec.gov', 'www.ishares.com', 'www.blackrock.com', 'fred.stlouisfed.org', 'site.financialmodelingprep.com', 'financialmodelingprep.com', 'finance.yahoo.com', 'api.justhodl.ai'}, hosts
    for part in ('wi_build.py', 'wi_scan.py', 'wi_things.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
            assert word not in text(*SRC, part), (part, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai.com', 'place_order', 'log_signal'):
        assert word not in src.lower(), word


def test_bond_numbers_and_the_look_through_stay_private():
    src = text(*SRC, 'lambda_function.py')
    assert 'ways-in-bank/v1/' in src
    js = text('jh-ways-in.js').lower()
    assert 'cusip' not in js and 'isin' not in js and 'ways-in-bank' not in js


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-ways-in', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-ways-in')


def test_page_reads_the_engine_and_says_what_the_tests_found():
    page, js = text('ways-in.html'), text('jh-ways-in.js')
    assert 'justhodl-ways-in' in page and '/data/ways-in.json' in js and '/data/ways-in/t/' in js
    assert 'No way of picking markets tested here beat simply holding the S&P 500' in js
