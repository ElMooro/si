"""Every US-listed fund's net assets, NAV and description from FMP, kept day by day (Khalid, 2026-11-30: "i want all
etf coverage and composition and inflows and outflows covered").

justhodl-etf-assets is a bank: once a day it asks FMP for its description of each fund and keeps the figure when it
has changed. FMP's figure is the issuer's own; for the funds no issuer file covers it is the flow series that remains
when ETF Global's feed (through Massive) is gone. It starts nothing, keeps no identifier, and never logs its key.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-assets')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '4 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_fmp_and_no_one_else_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-etf-assets', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-assets', 'source', 'ea_build.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)', src)) == {'financialmodelingprep.com'}
    for word in ('urllib', 'http.client', 'boto3', 'socket', 'os.environ'):
        assert word not in pure, 'the readers are pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'api.polygon.io', 'api.massive.com'):
        assert word not in src.lower(), word
    assert 'PER_SECOND' in src and 'pace.wait()' in src and 'REFUSALS' in src           # it asks at a set pace and stops when FMP says too many


def test_the_key_is_never_logged_and_no_identifier_is_kept():
    src = text('aws', 'lambdas', 'justhodl-etf-assets', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-assets', 'source', 'ea_build.py')
    assert src.count('print(') == 1 and 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src
    assert 'apikey=%s" % (t, key)' in src and not re.search(r'print\([^)]*(url|key\b)', src)
    assert not re.search(r'except [^\n]* as exc:[^\n]*\n[^\n]*(print|str\(exc\))', src)     # an error's text can carry the address: it is never kept
    fields = re.search(r'INFO_FIELDS = \((.*?)\)\n\n', pure, re.S).group(1)
    assert not re.search(r'cusip|isin|sedol|figi|lei', fields, re.I)
    assert 'for ours, theirs in INFO_FIELDS:' in pure and 'd.items()' not in pure        # a document is read by the named fields, never copied whole
    assert chr(64) not in src and chr(64) not in pure


def test_a_rounded_figure_never_makes_a_row():
    pure = text('aws', 'lambdas', 'justhodl-etf-assets', 'source', 'ea_build.py')
    assert 'FINE = 1e-4' in pure and 'if not rd.get("fine"):\n        return "coarse"' in pure
    assert 'if newest[3] == row[3]:\n            return "same"' in pure                # net assets that have not moved are no new reading, whatever the NAV says


def test_schedule_is_once_a_day_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-assets', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(52 11 * * ? *)' and cfg['timeout'] == 900 and len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-etf-assets')
    # it runs after the issuers' bank and before the universe that reads it
    bank = json.loads(text('aws', 'lambdas', 'justhodl-etf-bank', 'config.json'))['eventbridge_scheduler']['cron']
    uni = json.loads(text('aws', 'lambdas', 'justhodl-etf-universe', 'config.json'))['eventbridge_scheduler']['cron']
    minute = lambda c: int(c.split('(')[1].split()[1]) * 60 + int(c.split('(')[1].split()[0])      # noqa: E731
    assert minute(bank) < minute(sch['cron']) < minute(uni)
