"""Regime board (Khalid, 2026-12-17 05:34 UTC: best assets, stocks and ETFs for the current rates, inflation, liquidity,
risk and carry regime, ranked by risk with how much to expect and how long to hold, "run against history before
presenting it").

justhodl-regime-board reads FRED, Financial Modeling Prep, Kenneth French's data library and documents already on the
site; it starts nothing and logs no signal. Its core is pure and tested on synthetic data, including that a read never
uses a month whose outcome was not yet known."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-regime-board')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def load(name):
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    sys.path.insert(0, os.path.join(ENGINE, '..', '..', 'shared'))
    spec = importlib.util.spec_from_file_location(name + '_under_test', os.path.join(ENGINE, 'source', name + '.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=400)
    assert run.returncode == 0 and '0 failed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-regime-board', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org',
                     'fred.stlouisfed.org', 'mba.tuck.dartmouth.edu'}, hosts
    for f in ('rb_core.py', 'rb_universe.py'):
        pure = text('aws', 'lambdas', 'justhodl-regime-board', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'datetime.now', 'date.today'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_banks_stay_private():
    src = text('aws', 'lambdas', 'justhodl-regime-board', 'source', 'lambda_function.py')
    for name in ('OWN_BANK', 'RISK_BANK'):
        bank = re.search(r'%s = "([^"]+)"' % name, src).group(1)
        assert not bank.startswith('data/') and bank.endswith('/')


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-regime-board', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-regime-board')


def test_sp500_first_and_honest_settings():
    U = load('rb_universe')
    C = load('rb_core')
    assert U.ASSET_CLASSES[0][0] == 'SPY' and U.BENCH == 'SPY'
    assert C.TEST_FROM >= '2001-01' and C.FEATURE_FROM <= '1990-01' and C.SHRINK > 0 and C.GAP >= 1
    src = text('aws', 'lambdas', 'justhodl-regime-board', 'source', 'lambda_function.py')
    assert 'survivorship' in src


def test_page_reaches_go_and_the_desktop():
    go = text('jh-chart-bbgo.js')
    for cid, href in (('RGM', '/regime-board.html'), ('RGMT', '/regime-board.html#s-test')):
        assert re.search(r'id: "%s"[^\n]*href: "%s"' % (cid, re.escape(href)), go), cid
    assert 'page:/regime-board.html|' in text('desktop', 'registry.json')
    page = text('regime-board.html')
    assert '/jh-regime-board.js' in page and '/sidebar.js' in page and '/jh-nav-drawer.js' in page
    for el in ('rb-pillars', 'rb-readings', 'rb-hchart', 'rb-analogs', 'rb-table', 'rb-scatter', 'rb-curve', 'rb-ic', 'rb-eras', 'rb-verdict', 'rb-sources'):
        assert 'id="%s"' % el in page, el
    js = text('jh-regime-board.js')
    for el in re.findall(r"\$\('(rb-[a-z0-9-]+)'\)", js):
        assert 'id="%s"' % el in page, el
    assert 'href="/regime-board.html"' in text('risk-engine.html') and 'href="/regime-board.html"' in text('return-outlook.html')
