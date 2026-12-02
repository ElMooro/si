"""Every option chain our engines read, kept once a day (Khalid, 2026-12-01: "Options bank from Cboe").

justhodl-options-bank is the one engine that asks a provider for option chains: Cboe's delayed chain of each underlying,
once a day after the US options session, one write-once document a chain a session, outside data/.  Engines read it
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
    assert run.returncode == 0 and '18 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_cboe_only_holds_no_key_and_keeps_the_chains_outside_data():
    src = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'ob_build.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)/', src)) == {'cdn.cboe.com'}
    assert 'ROOT = "options-bank/cboe/"' in src and 'CHAIN = ROOT + "%s/%s/%s.json.gz"' in src and 'MANIFEST = ROOT + "manifest.json.gz"' in src
    assert 'managed_secret' not in src and 'ssm' not in src.lower() and 'apikey' not in src.lower()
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
    assert 'MIN_CONTRACTS = 20' in pure and 'SAME = 0.98' in pure and 'no session' in pure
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


def test_it_is_not_in_service_until_a_permitted_source_exists():
    """Cboe answers HTTP 403 to a client that says who it is (ops 7133, 7134) and its site terms keep the data to personal,
    non-commercial use.  The engine is not scheduled and not deployed; the source is Khalid's decision."""
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-options-bank', 'config.json'))
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert 'eventbridge_scheduler' not in cfg and 'schedule' not in cfg and cfg['description'].startswith('NOT IN SERVICE')
    src = text('aws', 'lambdas', 'justhodl-options-bank', 'source', 'lambda_function.py')
    assert int(re.search(r'^BUDGET_S = (\d+)', src, re.M).group(1)) < cfg['timeout']
    man = json.loads(text('config', 'schedule-manifest.json'))
    assert not [s for s in man['schedules'] if 'options-bank' in s['name']], 'no schedule points at a function that is not there'
