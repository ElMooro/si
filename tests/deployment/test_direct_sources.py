"""FRED's numbers from their own publishers (Khalid, 2026-12-24: "Keep fred and also get those numbers from their main sources
directly").

justhodl-direct-sources reads each publisher's own file and compares it with FRED; aws/shared/direct_stand_in lets an engine that
asks FRED use the publisher's number when FRED is missing or late. FRED is asked first everywhere, and nothing of it is removed."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-direct-sources')
sys.path.insert(0, os.path.join(ROOT, 'scripts', 'direct_sources'))


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_rules_are_pure_and_the_engine_starts_nothing():
    for f in ('ds_read.py', 'ds_core.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    code = text(SRC, 'source', 'lambda_function.py').lower()
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'delete_object'):
        assert word not in code, word


def test_only_the_list_and_the_late_readings_are_public():
    code = text(SRC, 'source', 'lambda_function.py')
    assert 'ROOT, OUT, LATE = "data/warm/direct/", "data/direct-sources.json", "data/direct-late.json"' in code
    assert code.count('public=True') == 2


def test_every_address_is_a_publisher_not_fred():
    m = json.loads(text(SRC, 'source', 'ds_map.json'))
    assert len(m['series']) > 500 and not any('stlouisfed' in f['url'] or 'api_key' in f['url'].lower() for f in m['files'].values())
    for sid in ('DGS10', 'DGS2', 'WALCL', 'GDP', 'CPIAUCSL', 'UNRATE', 'PAYEMS', 'SOFR', 'M2SL', 'RSAFS', 'NFCI', 'MORTGAGE30US'):
        assert sid in m['series'], sid
    none = {i for g in m['none'] for i in g['ids']}
    assert {'SP500', 'VIXCLS', 'BAMLH0A0HYM2'} <= none


def test_the_stand_in_is_first_in_its_engines_and_absent_where_it_must_be():
    import install_stand_in as I
    want = set(I.engines())
    have = {d for d in os.listdir(I.LAMBDAS) if I.MARK in ((I.LAMBDAS / d / 'source' / 'lambda_function.py').read_text(encoding='utf-8', errors='ignore') if (I.LAMBDAS / d / 'source' / 'lambda_function.py').exists() else '')}
    assert not have & I.NEVER and len(have) >= 150 and have <= want | have
    for d in have:
        code = (I.LAMBDAS / d / 'source' / 'lambda_function.py').read_text(encoding='utf-8')
        shim = re.search(r'^\s*import _fred_shim', code, re.M)
        assert not shim or code.index(I.MARK) < shim.start(), d       # an engine's own FRED helper wraps it


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-direct-sources')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])      # once a day
