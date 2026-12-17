"""Risk versus reward meter (Khalid, 2026-12-17 05:28 UTC, "Build all of them", on a list of ways funds weigh what they
risk against what they could make: reward to risk, expected value, Sharpe/Sortino/Calmar, excursion, Monte Carlo,
capture against the S&P 500, options payoff maps).

justhodl-risk-reward reads the portfolio risk engine's private bank (read only) and Financial Modeling Prep / FRED,
writes data/risk-reward.json and per-symbol files, starts nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-risk-reward')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def load(name):
    spec = importlib.util.spec_from_file_location(name + '_rr_under_test', os.path.join(ENGINE, 'source', name + '.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and ' 0 failed' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_fmp_and_fred():
    src = text('aws', 'lambdas', 'justhodl-risk-reward', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org',
                     'fred.stlouisfed.org'}, hosts
    for f in ('rr_math.py', 'rr_build.py', 'rr_universe.py'):
        pure = text('aws', 'lambdas', 'justhodl-risk-reward', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_banks_stay_private_and_the_risk_engine_bank_is_only_read():
    src = text('aws', 'lambdas', 'justhodl-risk-reward', 'source', 'lambda_function.py')
    for name in ('BANK', 'RE_BANK'):
        bank = re.search(r'^%s = "([^"]+)"' % name, src, re.M).group(1)
        assert not bank.startswith('data/') and bank.endswith('/')
    assert 'put_json(client, RE_BANK' not in src.replace(' ', ' ')


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-risk-reward', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-risk-reward')


def test_sp500_first_and_history_from_1996():
    U = load('rr_universe')
    assert U.BENCH == 'SPY' and U.KEY[0] == 'SPY' and U.SINCE <= '1996-01-02'


def test_page_go_and_app_entry():
    root = os.path.join(os.path.dirname(__file__), "..", "..")
    page = open(os.path.join(root, "risk-reward.html")).read()
    assert "jh-risk-reward.js" in page and "#000" in page
    go = open(os.path.join(root, "jh-chart-bbgo.js")).read()
    assert 'id: "RISKR"' in go and "/risk-reward.html" in go
    reg = open(os.path.join(root, "desktop", "registry.json")).read()
    assert "page:/risk-reward.html|" in reg
    js = open(os.path.join(root, "jh-risk-reward.js")).read()
    assert "fetch(" in js and "anthropic" not in js.lower() and "openai" not in js.lower()
