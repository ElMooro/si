"""Every 13F filer, every security (Khalid, 2026-11-29: "institutional money and actions buying and selling is extremely
important to me and i want to implement it to the fullest").

justhodl-institutions reads the SEC's 13F data sets the warehouse already keeps (and the EDGAR harvest beside them) into
one comparison of two quarters. It asks no provider, starts nothing, and publishes no CUSIP.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-institutions')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '19 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_warehouse_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-institutions', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-institutions', 'source', 'inst_build.py')
    assert not re.findall(r'https?://', src + pure), 'no address is asked'
    for word in ('urllib', 'requests', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    for word in ('urllib', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard'):
        assert word not in src, word
    assert src.count('print(') == 1                                   # the one summary line


def test_what_it_reads_is_what_the_sec_bank_writes():
    src = text('aws', 'lambdas', 'justhodl-institutions', 'source', 'lambda_function.py')
    bank = text('aws', 'lambdas', 'justhodl-sec-datasets', 'source', 'lambda_function.py')
    sets = text('aws', 'lambdas', 'justhodl-sec-datasets', 'source', 'sec_sets.py')
    assert 'SEC_MANIFEST = "data/warm/sec-datasets/manifest.json"' in src
    assert 'OUT_PREFIX' in bank and 'MANIFEST_KEY = OUT_PREFIX + "manifest.json"' in bank
    assert '"form13f"' in sets and 'form13f\\.zip$' in sets
    assert '.get("form13f")' in src and 'rec.get("key")' in src


def test_no_identifier_is_published():
    src = text('aws', 'lambdas', 'justhodl-institutions', 'source', 'lambda_function.py')
    # a security FMP cannot name lives under '#' + CUSIP inside the run and is published by name only
    assert 'tk = None if ident_.startswith("#") else ident_' in src
    assert "m.ident NOT LIKE '#%'" in src                             # the quarter files hold tickers only
    assert 'if tk is None:' in src and 'unnamed.append(row)' in src
    assert src.count('"cusip"') == 1 and 'p.get("cusip")' in src        # read once, from FMP's file, to name a security
    for row_field in ('"isin"', '"figi"', '"sedol"'):
        assert row_field not in src, row_field
    assert 'OUT = "data/institutions"' in src and 'WARM = "data/warm/institutions/"' in src


def test_schedule_is_once_a_day_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-institutions', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(22 23 * * ? *)' and cfg['timeout'] == 900 and cfg['memory'] == 6144 and cfg['ephemeral_storage'] == 8192      # its first run used 2,840 of 3,008 MB: no room for a larger quarter
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-institutions')
    bank = json.loads(text('aws', 'lambdas', 'justhodl-sec-datasets', 'config.json'))['eventbridge_scheduler']['cron']
    assert bank == 'cron(47 22 * * ? *)'                               # the bank runs first; this reads what it kept
