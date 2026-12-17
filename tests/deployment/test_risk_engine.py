"""Portfolio risk engine (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them", on a list that included a
portfolio risk engine with value at risk, expected loss in a crash and 2008, 2020 and 2022 crisis replays).

justhodl-risk-engine keeps the per-symbol daily returns since 1996 that risk-engine.html needs; the page does the
portfolio math in the browser. It reads Financial Modeling Prep, FRED and two documents already on the site, starts
nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-risk-engine')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def load(name):
    spec = importlib.util.spec_from_file_location(name + '_under_test', os.path.join(ENGINE, 'source', name + '.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '0 failed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_fmp_and_fred():
    src = text('aws', 'lambdas', 'justhodl-risk-engine', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org',
                     'fred.stlouisfed.org'}, hosts
    for f in ('re_build.py', 're_universe.py'):
        pure = text('aws', 'lambdas', 'justhodl-risk-engine', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_bank_stays_private():
    src = text('aws', 'lambdas', 'justhodl-risk-engine', 'source', 'lambda_function.py')
    bank = re.search(r'BANK = "([^"]+)"', src).group(1)
    assert not bank.startswith('data/') and bank.endswith('/')
    assert '+ ".json.gz"' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-risk-engine', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-risk-engine')


def test_crises_and_sp500_first():
    U = load('re_universe')
    assert [c['id'] for c in U.CRISES if c.get('core')] == ['gfc08', 'covid20', 'rates22']
    assert U.CAL_FROM <= '1996-01-02' and U.FIXED[0][0] == 'SPY' and U.REFERENCE[0]['name'] == 'S&P 500'
    assert all(c['from'] < c['to'] for c in U.CRISES)


def test_page_reaches_go_and_the_desktop():
    go = text('jh-chart-bbgo.js')
    for cid, href in (('RISK', '/risk-engine.html'), ('VAR', '/risk-engine.html#s-var'), ('CRSH', '/risk-engine.html#s-crisis')):
        assert re.search(r'id: "%s"[^\n]*href: "%s"' % (cid, re.escape(href)), go), cid
    reg = text('desktop', 'registry.json')
    assert 'page:/risk-engine.html|' in reg
    page = text('risk-engine.html')
    assert '/jh-risk-engine.js' in page and '/sidebar.js' in page and '/jh-nav-drawer.js' in page
    assert 'href="/risk-engine.html"' in text('portfolio-lab.html')
