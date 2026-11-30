"""Fund issuers' own figures, kept day by day (Khalid, 2026-11-29: "add these to my system from as many sources as
possible: etf flows and holding ...").

justhodl-etf-bank asks the issuers that publish their funds' shares outstanding every day and keeps what they answer,
so a fund's flow can be computed from the warehouse when ETF Global's feed (through Massive) is gone. It is a bank:
it asks, it keeps, it starts nothing; no holding row keeps an identifier.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-bank')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_the_issuers_and_no_one_else():
    src = text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'eb_parse.py')
    hosts = set(re.findall(r'https://([a-z0-9.\-]+)', src))
    assert hosts == {'www.ishares.com', 'www.blackrock.com', 'www.ssga.com', 'dng-api.invesco.com', 'www.invesco.com', 'accounts.profunds.com', 'www.direxion.com'}, hosts
    assert 'if not url.startswith(HOSTS):' in src                       # nothing outside the list is ever asked
    for word in ('urllib', 'http.client', 'boto3', 'socket'):
        assert word not in pure, 'the readers are pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'api.polygon.io', 'api.massive.com', 'apikey'):
        assert word not in src.lower(), word
    assert src.count('print(') == 1


def test_no_identifier_is_kept():
    pure = text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'eb_parse.py')
    src = text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'lambda_function.py')
    assert 'DROP = re.compile(r"cusip|isin|sedol|figi", re.I)' in pure and 'rows = E.clean_rows(rows)' in src
    # the holdings readers name the columns they keep; none of them is an identifier
    for field in re.findall(r'\("(\w+)", \(', pure):
        assert not re.search(r'cusip|isin|sedol|figi', field, re.I), field
    assert '"cusip": h' not in pure and "rec.get(\"Cusip\")" not in pure


def test_schedule_is_once_a_day_and_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-bank', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert sch['cron'] == 'cron(40 11 * * ? *)' and cfg['timeout'] == 900
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-etf-bank')
