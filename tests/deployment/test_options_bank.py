"""Every option chain our engines read, kept once a day (Khalid, 2026-12-01: "Options bank from Cboe"; 2026-12-11: "Fix the
next three" - Cboe refuses an honest client and Massive stopped answering option snapshots, so the bank reads Alpaca's
free option snapshots once Khalid's keys are in SSM).

justhodl-options-bank is the one engine that asks a provider for option chains: Alpaca's option snapshots and contract
list of each underlying, once a day after the US options session, one write-once document a chain a session, outside
data/.  Engines read it
through aws/shared/options_bank_read.py, which also answers a Massive option request from the bank in Massive's own
envelope - so the day Massive stops answering, the engines that asked it go on.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-options-bank')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '22 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_alpaca_only_reads_its_keys_from_ssm_and_keeps_the_chains_outside_data():
    src = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'ob_build.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)', src)) == {'data.alpaca.markets', 'paper-api.alpaca.markets', 'api.alpaca.markets', 'justhodl.ai'}
    assert 'ROOT = "options-bank/cboe/"' in src and 'CHAIN = ROOT + "%s/%s/%s.json.gz"' in src and 'MANIFEST = ROOT + "manifest.json.gz"' in src
    assert 'KEY_ID = "/justhodl/alpaca/api-key-id"' in src and 'KEY_SECRET = "/justhodl/alpaca/api-secret-key"' in src and 'WithDecryption=True' in src
    assert '"feed": "indicative"' in src, 'the free plan\'s option feed'
    assert 'managed_secret' not in src and 'apikey' not in src.lower() and 'print(auth' not in src
    assert 'Origin' not in src and 'Referer' not in src, 'it says who it is; it does not pose as a browser on their site'
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns'):
        assert word not in src, word


def test_a_chain_is_written_once_a_session_and_a_holiday_is_not_a_session():
    src = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'ob_build.py')
    assert 'done = {s for s, v in state["symbols"].items() if v.get("session") == session}' in src and 'todo = [s for s in names if s not in done]' in src
    assert 'SENTINEL = "SPY"' in src and 'nothing is written without it' in src
    assert 'MIN_CONTRACTS = 20' in pure and 'SAME = 0.98' in pure and 'no session' in pure and 'B.idle(doc) or B.check(doc, before_of(SENTINEL))' in src
    assert 'def session_of(now):' in pure and '16 * 60 + 15' in pure


def test_every_underlying_an_engine_asks_a_chain_for_is_on_the_list():
    pure = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'ob_build.py')
    core = set(re.search(r'CORE = \((.*?)\)\.split\(\)', pure, re.S).group(1).replace('"', ' ').split())
    desk = text('aws', 'lambdas', 'justhodl-options-analytics', 'source', 'lambda_function.py')
    universe = set(re.findall(r'"([A-Z.]+)"', re.search(r'UNIVERSE = \[(.*?)\n\]', desk, re.S).group(1)))
    assert len(universe) >= 150 and not universe - core, sorted(universe - core)
    assert {'SPY', 'QQQ', 'IWM', 'DIA', 'GLD', 'TLT', 'IBIT', 'VXX', 'HYG', 'USO'} <= core


def test_the_reader_answers_in_massives_envelope_and_says_what_it_is():
    read = text('aws', 'shared', 'options_bank_read.py')
    assert 'ROOT = "options-bank/cboe/"' in read and 'MAX_AGE_DAYS = 5' in read
    assert 'HOSTS = ("api.polygon.io", "api.massive.com")' in read and '"stand_in": _stand_in(doc)' in read
    assert 'body["next_url"] = "https://%s%s?cursor=%s" % (u.netloc, u.path' in read, 'a next page stays on the host that was asked'
    assert "out[\"greeks\"] = {}" in read, 'no volatility quoted = no greeks, never a zero'
    assert 'urlopen' not in read and 'http.client' not in read, 'the reader asks no provider'
    assert '\x40' not in read


def test_it_runs_on_weekdays_after_the_close_and_waits_for_the_keys():
    """Scheduled from the day it is deployed; until Alpaca's keys are stored a run asks nothing and writes nothing."""
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-options-bank', 'config.json'))
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    sc = cfg['eventbridge_scheduler']
    assert sc['schedule_name'] == 'justhodl-options-bank-daily' and sc['cron'] == 'cron(40 21 ? * MON-FRI *)' and sc['timezone'] == 'UTC'
    src = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'lambda_function.py')
    assert int(re.search(r'^BUDGET_S = (\d+)', src, re.M).group(1)) < cfg['timeout']
    assert 'waiting_for_keys' in src and src.index('auth = keys()') < src.index('if SENTINEL in todo')
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sc['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sc['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-options-bank')
