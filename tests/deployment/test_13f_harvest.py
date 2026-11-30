"""13F holdings reports read from EDGAR as they are filed (Khalid, 2026-11-29: "institutional money and actions
buying and selling is extremely important to me and i want to implement it to the fullest").

The SEC bundles a quarter's 13F filings into a data set weeks after they are in. justhodl-13f-harvest reads the
filings themselves, once a day, into the data sets' own layout, so justhodl-institutions reads the September quarter
in November. It is a bank: it asks the SEC, it keeps, it starts nothing. Its file holds identifiers and stays beside
the raw data sets, outside data/; what it publishes under data/ is counts.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-13f-harvest')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '7 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_the_sec_and_no_one_else_never_faster_than_the_sec_allows():
    src = text('aws', 'lambdas', 'justhodl-13f-harvest', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-13f-harvest', 'source', 'hv_parse.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)', src)) == {'www.sec.gov'}
    assert 'if not url.startswith(ARCHIVE):' in src                     # nothing outside the SEC's archive is ever asked
    assert 'RATE = float(os.environ.get("RATE", "6"))' in src and '_NEXT[0] = max(time.time(), _NEXT[0]) + 1.0 / RATE' in src      # one gate for every thread; the SEC asks for no more than ten a second
    assert 'if refused >= 6:' in src                                    # refused: it stops and waits for the next day
    for word in ('urllib', 'http.client', 'boto3', 'socket'):
        assert word not in pure, 'the reader is pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'apikey', 'api_key'):
        assert word not in src.lower(), word
    assert src.count('print(') == 1


def test_the_contact_header_is_sent_and_never_said():
    src = text('aws', 'lambdas', 'justhodl-13f-harvest', 'source', 'lambda_function.py')
    assert src.count('edgar.USER_AGENT') == 1 and '"User-Agent": edgar.USER_AGENT' in src, 'used once, as a header'
    assert chr(64) not in src and chr(64) not in text('aws', 'lambdas', 'justhodl-13f-harvest', 'source', 'hv_parse.py'), 'no address is written in this engine'
    for line in src.split('\n'):
        if 'log.append(' in line or 'print(' in line or 'manifest' in line and '=' in line:
            assert 'USER_AGENT' not in line and 'headers' not in line, line


def test_identifiers_stay_beside_the_raw_data_sets_and_what_is_published_is_counts():
    src = text('aws', 'lambdas', 'justhodl-13f-harvest', 'source', 'lambda_function.py')
    assert 'HARVEST_PREFIX = "sec-datasets/harvest13f/"' in src and 'key = HARVEST_PREFIX + "harvest-%s.zip" % start' in src
    assert 'ROOT = "data/warm/13f-harvest/"' in src
    body = src[src.index('    manifest = {'):src.index('    out = {"ok": True, **manifest')]
    for word in ('cusip', 'info"]', 'kept'):
        assert word not in body.lower(), 'the manifest holds counts: ' + word
    inst = text('aws', 'lambdas', 'justhodl-institutions', 'source', 'lambda_function.py')
    assert 'HARVEST_PREFIX = "sec-datasets/harvest13f/"' in inst, 'the reader looks where the bank writes'


def test_schedule_is_once_a_day_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-13f-harvest', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(23 9 * * ? *)' and cfg['timeout'] == 900 and len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-13f-harvest')
