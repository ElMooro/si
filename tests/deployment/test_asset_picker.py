"""The asset picker (Khalid, 2026-12-17: "biggest gains smallest risk in all asset classes but they have to be
picked perfectly with no error"; the picking stocks / ETFs ideas 11-16 of his list).

justhodl-asset-picker ranks S&P 500 stocks, funds and every asset class by an estimate of the next 12 months for
the risk, and shows each signal's record tested month by month since 1996 on what was known at the time. It reads
FMP, FRED and the site's own banks, writes its documents and its private bank, and starts nothing."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
NAME = 'justhodl-asset-picker'
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', NAME)


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '12 tests passed' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_a_whole_run_on_a_made_up_market():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'sim_run.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and 'SIM OK' in run.stdout, run.stdout[-1500:] + run.stderr[-1500:]


def test_it_starts_nothing_and_asks_only_its_sources():
    src = text('aws', 'lambdas', NAME, 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org', 'fred.stlouisfed.org', 'www.sec.gov'}, hosts
    for name in ('pk_assets', 'pk_backtest', 'pk_etf', 'pk_signals', 'pk_universe'):
        pure = text('aws', 'lambdas', NAME, 'source', name + '.py')
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in pure, (name, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'wsts'):
        assert word not in src.lower(), word
    assert 'chain_guard.begin(event, context)' in src
    outs = set(re.findall(r'(?<!def )put_json\(client, (\w+)', src))
    assert outs <= {'DOC', 'RECORD', 'IDEAS', 'LIVE', 'STATE', 'bkey'}, outs
    assert 'BANK = "asset-picker-bank/"' in src           # the price and statement bank stays private (not data/)


def test_no_look_ahead_rules_stay_in_the_code():
    src = text('aws', 'lambdas', NAME, 'source', 'lambda_function.py')
    sig = text('aws', 'lambdas', NAME, 'source', 'pk_signals.py')
    bt = text('aws', 'lambdas', NAME, 'source', 'pk_backtest.py')
    assert 'U.membership(' in src and 'U.ever_members(' in src        # members as of each month, former ones too
    assert 'first_release=True' in src                              # regime from values as first published
    assert 'x[0] <= days[-1]' in src                                # no part-month counted as a whole one
    assert 'def known_day' in sig and 'filing' in sig               # statements from their filing day
    assert 'SPLIT = "2011-01-01"' in bt


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', NAME, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:' + NAME)


def test_bank_order_has_no_repeats():
    """A fund ticker can also be a former member's; a repeated ticker made 'read' stop 4 short of 'of' for ever (Dec 17)."""
    src = open(os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-asset-picker', 'source', 'lambda_function.py'), encoding='utf-8').read()
    m = re.search(r'\n    order = (.+?)\n    fund_set', src, re.S)
    assert m and 'dict.fromkeys(' in m.group(1), 'the fill order must drop repeated tickers'
