"""Holdings from more issuers, every asset class (Khalid, 2026-11-30: "Holdings from more issuers (Vanguard, Schwab,
WisdomTree, VanEck, State Street's workbooks, First Trust, Global X, ARK). i want to cover as many issuers as possible
and i want you to cover all asset classes not just stocks").

justhodl-etf-issuers is a bank: it asks the issuers' own hosts and no other, keeps no identifier, starts nothing, and
says plainly which issuers refuse it.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-issuers')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '6 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_the_issuers_own_hosts_only():
    src = text('aws', 'lambdas', 'justhodl-etf-issuers', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-issuers', 'source', 'ei_parse.py')
    hosts = set(re.findall(r'https://([^/"\s]+)/', src))
    assert hosts == {'www.ssga.com', 'investor.vanguard.com', 'www.ftportfolios.com', 'assets.globalxetfs.com', 'assets.ark-funds.com', 'kraneshares.com', 'accounts.profunds.com', 'yieldmaxetfs.com',
                     'www.innovatoretfs.com', 'www.vaneck.com'}, hosts
    assert 'if not url.startswith(HOSTS):' in src and not re.findall(r'https?://', pure)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'delete_object', 'ssm', 'api_key', 'apikey'):
        assert word not in src, word
    for word in ('urllib', 'boto3', 'socket', 'requests'):
        assert word not in pure, 'the readers are pure: ' + word
    assert src.count('print(') == 1 and 'Schwab and WisdomTree refuse a' in src
    assert 'SSGA_LEDGER = "data/warm/etf-bank/ledger/ssga.json.gz"' in src and 'LEDGER = ROOT + "ledger/%s.json.gz"' in text('aws', 'lambdas', 'justhodl-etf-bank', 'source', 'lambda_function.py')


def test_no_identifier_is_read_or_kept():
    pure = text('aws', 'lambdas', 'justhodl-etf-issuers', 'source', 'ei_parse.py')
    assert 'DROP = re.compile(r"cusip|isin|sedol|figi|identifier", re.I)' in pure and 'if not label or DROP.search(label):' in pure and 'if not DROP.search(k)' in pure
    for word in ('"cusip"', "'cusip'", '"isin"', '"sedol"', 'e.get("cusip")', 'e.get("isin")', 'e.get("sedol")'):
        assert word not in pure.lower().replace('r"cusip|isin|sedol|figi|identifier"', ''), word
    assert 'if not id_shaped(w)' in pure, 'a word shaped like an identifier is taken out of a name'


def test_config_and_schedule_once_a_day_before_the_universe():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-issuers', 'config.json'))
    assert cfg['timeout'] == 900 and len(cfg['description']) <= 256
    sch = cfg['eventbridge_scheduler']
    assert sch['schedule_name'] == 'justhodl-etf-issuers-daily' and sch['cron'] == 'cron(26 11 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-etf-issuers')
    uni = [s for s in man['schedules'] if s['name'] == 'justhodl-etf-universe-daily'][0]
    assert uni['expr'] == 'cron(12 12 * * ? *)', 'the universe reads what this bank kept forty minutes before'
