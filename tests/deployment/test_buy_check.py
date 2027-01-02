"""The buy checklist and its screener (Khalid, 2026-12-21 16:59 UTC: "Add 2 engines: first that would help me analyze a stock , etf or
any other asset class i wanna buy ... And at the top it should tell me if i should.buy that stock or not based on macro and that stock
and if not it should tell me why. Put the icon for it below go"; 17:03 UTC: "The 2nd engine would give a list of stocks and etfs and
asset classes that fit that criteria"; 17:12 and 17:13 UTC: manufacturing, industrial production, crisis signs, unemployment).

justhodl-buy-check reads free sources and the system's own banks and documents. It starts nothing, sends nothing and writes only its
own documents."""
import json
import os
import re
import subprocess
import sys
import hashlib

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-buy-check')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '18 tests passed of 18' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_modules_known_hosts_and_own_writes():
    src = text('aws', 'lambdas', 'justhodl-buy-check', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?%]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'justhodl-data-proxy.raafouis.workers.dev', 'justhodl.ai', 'query1.finance.yahoo.com',
                     'data-api.ecb.europa.eu', 'data.ecb.europa.eu', 'api.fiscaldata.treasury.gov', 'fiscaldata.treasury.gov', 'finance.yahoo.com', 'markets.newyorkfed.org', 'www.newyorkfed.org', 'data-explorer.oecd.org'}, hosts
    for mod in ('bc_tech.py', 'bc_rules.py', 'bc_macro.py', 'bc_test.py'):
        pure = text('aws', 'lambdas', 'justhodl-buy-check', 'source', mod)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'import random'):
            assert word not in pure, (mod, word)
    for f in ('lambda_function.py', 'bc_screen.py'):
        s = text('aws', 'lambdas', 'justhodl-buy-check', 'source', f).lower()
        for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal', 'delete_object'):
            assert word not in s, (f, word)
    writes = set(re.findall(r'"(data/buy-check[^"]*)"', src))
    assert writes == {'data/buy-check.json', 'data/buy-check/history.json', 'data/buy-check/screener.json', 'data/buy-check/_state.json',
                      'data/buy-check/asset-record.json'}, writes


def test_leaders_tape_is_the_leaders_engines_own():
    mine = open(os.path.join(ENGINE, 'source', 'leaders_tape.py'), 'rb').read()
    theirs = open(os.path.join(ROOT, 'aws/lambdas/justhodl-leaders/source/leaders_tape.py'), 'rb').read()
    assert hashlib.sha256(mine).hexdigest() == hashlib.sha256(theirs).hexdigest()


def test_every_rule_he_named_is_read():
    m = text('aws', 'lambdas', 'justhodl-buy-check', 'source', 'bc_macro.py')
    assert 'ORDER = ["spx", "dxy", "credit", "junk", "angel", "rates", "fed", "repo", "fails", "infl", "ciss", "world", "lei", "cycle", "mfg", "jobs", "crisis"]' in m
    for sid in ('BAMLH0A0HYM2SYTW', 'WSHOSHO', 'WALCL', 'SOFR', 'CPIAUCSL', 'INDPRO', 'IPMAN', 'LASV832URN', 'CAUR', 'LNS14000031', 'NFCI', 'VIXCLS', 'BAMLHYH0A0HYM2TRIV', 'BAMLHYH0A1BBTRIV', 'GDPC1', 'SAHMREALTIME'):
        assert sid in m, sid
    r = text('aws', 'lambdas', 'justhodl-buy-check', 'source', 'bc_rules.py')
    assert 'REQUIRED = ["own", "sector", "flows", "base", "resil", "tech"]' in r and 'PREFERRED = ["sr3m", "theme", "ath"]' in r
    assert "dd <= -0.5" in r
    t = text('aws', 'lambdas', 'justhodl-buy-check', 'source', 'bc_test.py')
    assert 'SPLIT = date(2010, 12, 31).toordinal()' in t


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-buy-check', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-buy-check')


def test_pages_icon_and_go_commands():
    for page in ('buy-check.html', 'buy-screener.html'):
        h = text(page)
        assert '/jh-buy-check.js' in h and '<meta name="jh-primary-engine" content="justhodl-buy-check">' in h
    h = text('buy-check.html')
    assert h.index('/jh-buy-check.js') < h.index('/jh-chart-dock-tech.js') < h.index('/jh-chart-dock-research.js'), 'the panel stand-in must exist before the tabs load'
    cats = text('jh-tool-cats.js')
    assert '{ id: "t-buy", label: "Buy checklist"' in cats and 'top: true' in cats
    # Since 2026-12-27 one rule, shared with the site: GO, the icons marked top (this one), Chart, his AI icons, then the rest.
    assert "JHToolCats.firstOrder(['go', 'home'].concat(QUICK.map(x => x.q)))" in text('desktop', 'src', 'renderer', 'shell.js')
    out = subprocess.run(['node', '-e', 'const T = require("./jh-tool-cats.js"); console.log(JSON.stringify([T.firstOrder(["go", "home", "q-1"].concat(T.cats.map(c => c.id))), T.cats.filter(c => c.under === "home").map(c => c.id), T.cats.filter(c => c.top).map(c => c.id)]))'],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout
    order, under, top = json.loads(out)
    assert 't-buy' in top and under and order[:2 + len(under) + len(top)] == ['go'] + top + ['home'] + under
    go = text('jh-chart-bbgo.js')
    for cmd in ('BUY', 'BUYSCR', 'BUYMAC', 'BUYREC'):
        assert '{ id: "%s", ' % cmd in go, cmd
    assert 'page:/buy-check.html|' in text('desktop', 'registry.json')
