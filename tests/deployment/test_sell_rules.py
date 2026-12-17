"""When to sell (Khalid, 2026-12-17: "And also we should add stratgies about when to sell not only when to buy").

justhodl-sell-rules tests 19 sell rules on every buy since 1996 across asset classes against holding twelve months
(data/sell-rules.json) and reads every symbol today (data/sell-signals.json); sell.html shows both and jh-sell-rules.js
gives other pages a sell chip. It reads Financial Modeling Prep, FRED and documents already on the site, starts nothing
and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-sell-rules')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '0 failed' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_fmp_and_fred():
    src = text('aws', 'lambdas', 'justhodl-sell-rules', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'financialmodelingprep.com', 'api.stlouisfed.org', 'fred.stlouisfed.org'}, hosts
    for f in ('sr_rules.py', 'sr_universe.py'):
        pure = text('aws', 'lambdas', 'justhodl-sell-rules', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'time.time'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.inv' + 'oke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_banks_stay_private_and_outputs_are_public():
    src = text('aws', 'lambdas', 'justhodl-sell-rules', 'source', 'lambda_function.py')
    bank = re.search(r'\nBANK = "([^"]+)"', src).group(1)
    assert not bank.startswith('data/') and bank.endswith('/')
    for k in ('DOC', 'SIG', 'STATE'):
        assert re.search(r'\n%s = "data/' % k, src), k


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-sell-rules', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-sell-rules')
    taken = [x['name'] for sec in ('rules', 'schedules') for x in man[sec] if x['expr'] == sch['cron']]
    assert taken == [sch['schedule_name']], taken


def test_sp500_first_and_since_1996():
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    import sr_universe as U
    assert U.START == '1996-01-01' and U.FETCH_FROM <= '1995-01-01'
    assert U.CLASSES[0][0] == 'stock' and U.FUNDS[0] == 'SPY' and U.INDEXES[0] == '^GSPC'


def test_page_reaches_go_the_desktop_and_shares_the_chip():
    go = text('jh-chart-bbgo.js')
    for cid, href in (('SELL', '/sell.html'), ('EXIT', '/sell.html#s-board')):
        assert re.search(r'id: "%s"[^\n]*href: "%s"' % (cid, re.escape(href)), go), cid
    assert 'page:/sell.html|' in text('desktop', 'registry.json')
    page = text('sell.html')
    assert '/jh-sell-rules.js' in page and '/sidebar.js' in page and '/jh-nav-drawer.js' in page
    js = text('jh-sell-rules.js')
    assert 'root.JHSell = api.client(root)' in js and 'data-sell-t' in js
    shared = text('aws', 'shared', 'sell_signals.py')
    assert 'data/sell-signals.json' in shared and 'def read_sell_signals' in shared
