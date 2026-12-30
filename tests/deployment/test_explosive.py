"""Most explosive (Khalid, 2026-12-30 17:17 UTC: "tracks the stocks the most explosive stocks and etfs the ones that once they pump or
dump. They pump or dump big")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = ('aws', 'lambdas', 'justhodl-explosive', 'source')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, *SRC[:3], 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 7 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_bank_starts_nothing_and_calls_nobody():
    src = text(*SRC, 'lambda_function.py')
    assert set(re.findall(r'https://[a-z0-9.\-]+', src)) == {'https://sharadar.com'}          # the source's name, never called
    for part in ('xp_build.py', 'xp_core.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now', 'time.time'):
            assert word not in text(*SRC, part), (part, word)
    for word in ('urllib', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns.', 'anthropic', 'openai', 'log_signal', 'place_order'):
        assert word not in src.lower(), word


def test_licensed_prices_stay_private():
    build, record, bank = text(*SRC, 'xp_build.py'), text('scripts', 'explosive', 'record.py'), text('scripts', 'explosive', 'bank.py')
    fields = re.search(r'\nFIELDS = \[(.*?)\]', build, re.S).group(1)
    assert not re.search(r'"(close|open|high|low|price|px|volume)"', fields)
    assert 'ROOT = "explosive-bank/v1/"' in bank or '"explosive-bank/v1/"' in bank
    assert re.findall(r'put\("(data/[^"]+)"', record) == ['data/explosive/record.json']        # the one public file of the monthly record
    assert 'data/' not in re.sub(r'"""[\s\S]*?"""', '', bank)


def test_schedule_and_record_workflow():
    cfg = json.loads(text(*SRC[:3], 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-explosive')
    flow = text('.github', 'workflows', 'explosive-record.yml')
    assert "cron: '20 12 3 * *'" in flow and 'bank.py' in flow and 'record.py' in flow and 'contents: read' in flow


def test_page_icon_and_go_command_are_wired():
    page = text('explosive.html')
    assert 'content="justhodl-explosive"' in page and '/jh-explosive.js' in page and '/data/explosive/record.json' in text('jh-explosive.js')
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js') and '"t-boom"' in text('jh-tool-cats.js')
    go = text('jh-chart-bbgo.js')
    assert 'id: "EXPLO"' in go and 'id: "EXPNOW"' in go and '/explosive.html' in text('desktop', 'registry.json')


def test_a_split_after_the_banks_reload_is_no_dump():
    import pytest
    np = pytest.importorskip('numpy')
    sys.path.insert(0, os.path.join(ROOT, 'scripts', 'explosive'))
    try:
        import bank
    finally:
        sys.path.pop(0)
    days = ['d%02d' % i for i in range(10)]                                    # a 1-for-10 on d08; day files before d05 may or may not know it
    traded = np.array([5.0] * 8 + [50.0] * 2)
    for stored in ([5.0] * 8 + [50.0] * 2, [50.0] * 10):
        assert np.allclose(bank.one_share_count(np.arange(10), np.array(stored), traded, 5, [('d08', 0.1)], days), 50.0)


def test_returns_compound_and_count_only_finished_years():
    """Dec 30 2026: plain averages of the years read 14.6% for the S&P 500 where money held made 13.8%, and the open year counted only names that had stopped trading"""
    record = text('scripts', 'explosive', 'record.py')
    assert 'compound(T[a])) for a in ("ret", "spx")' in record and 'on = YEAR_ON.get(y)' in record and 'if g + i + h >= ND:' in record
    assert 'g + n < ND\n' not in record
