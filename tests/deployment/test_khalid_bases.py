"""Khalid's best setup (2027-01-02 01:57 UTC: "This is my best set ups that i want you to look for in khalid engine that looks for best opportunities")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = ('scripts', 'khalid_bases')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_its_own_tests_pass():
    run = subprocess.run([sys.executable, '-W', 'ignore', os.path.join(ROOT, *SRC, 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and 'ok 13 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_rules_are_pure_and_shared_with_the_long_test():
    for part in ('kb_core.py', 'kb_build.py', 'kb_cond.py', 'kb_double.py', 'kb_markets.py', 'kb_tape.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now', 'time.time'):
            assert word not in text(*SRC, part), (part, word)
    for part in ('run.py', 'record.py'):
        assert 'import kb_core as K' in text(*SRC, part)
    assert 'import fg_core as F' in text(*SRC, 'kb_double.py')                                    # one rule for a double bottom, here and on Fallen giants


def test_the_one_copp_switch_decides_what_is_a_buy():
    run, page = text(*SRC, 'run.py'), text('jh-khalid-bases.js')
    assert 'copp_gate.load(' in run and 'gate.of(' in run and not re.search(r'def copp\b', run)
    assert 'fresh(r) && r.open' in page and page.count('Buy setup') == 1                           # the only place the page says buy asks the switch first
    assert 'copp_gate' in text(*SRC, 'record.py') and 'G.states(' in text(*SRC, 'kb_tape.py')


def test_it_starts_nothing_and_keeps_prices_private():
    for part in os.listdir(os.path.join(ROOT, *SRC)):
        if part.endswith('.py'):
            for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'log_signal', 'place_order'):
                assert word not in text(*SRC, part).lower(), (part, word)
    store = text(*SRC, 'kb_store.py')
    assert 'BANK, OUT, DATA = "khalid-base-bank/v1/", "data/khalid-bases.json", "data/khalid-bases/"' in store
    bank = text(*SRC, 'bank.py')
    assert bank.count("s.put(") == bank.count("private=True") == 2 and 'DATA' not in bank and 'OUT' not in bank
    record = text(*SRC, 'record.py')
    assert record.count('s.put(') == 1 and 's.put(DATA + "record.json"' in record
    for crisis in ('"2008"', '"2019-20"', 'crisis-1998'):                                         # Khalid: "always they must have sustained 1998 crisis, 2008, 2019 crisis"
        assert crisis in record


def test_record_workflow_and_page():
    flow = text('.github', 'workflows', 'khalid-bases-record.yml')
    assert flow.count('cron:') == 1 and 'contents: read' in flow and flow.index('bank.py') < flow.index('record.py') < flow.index('khalid_bases/run.py')
    page = text('khalid.html')
    assert page.index('id="bases"') < page.index('id="loading"') < page.index('id="command"') and '/jh-khalid-bases.js' in page and page.index('data-view="bases"') < page.index('data-view="command"')
    assert '"bases"' in text('khalid.js')
    cats = text('jh-tool-cats.js')
    assert cats == text('desktop', 'src', 'shared', 'toolcats.js') and '"t-khalid"' in cats and cats.index('"t-khalid"') < cats.index('{ id: "t-assist"')
    go = text('jh-chart-bbgo.js')
    assert all('id: "%s"' % x in go for x in ('KHALID', 'KHELD', 'KBREAK', 'KBASE', 'KTEST'))
