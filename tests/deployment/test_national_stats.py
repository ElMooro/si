"""National statistics at the source (Khalid, 2026-12-22: "Look up where tradingview get their free sources from and any missing
ones to my system"): the official publishers behind TradingView's economic series, read once a day, free and without a key."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-national-stats')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def plans():
    return json.loads(text('aws', 'lambdas', 'justhodl-national-stats', 'source', 'ns_plans.json'))['publishers']


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, '-B', os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-800:]


def test_no_key_no_paid_source_and_only_its_own_files():
    src = text('aws', 'lambdas', 'justhodl-national-stats', 'source', 'lambda_function.py')
    read = text('aws', 'lambdas', 'justhodl-national-stats', 'source', 'ns_read.py')
    for word in ('ssm', 'secretsmanager', 'api_key', 'apikey', 'anthropic', 'openai', 'tradingview.com', 'tradingeconomics'):
        assert word not in (src + read).lower().replace("tradingview's", ''), word
    assert 'data/warm/natstats/' in src and 'data/national-stats.json' in src
    assert src.count('put_object') == 1 and 'delete_object' not in src


def test_library_and_search_know_every_publisher():
    names = {p['slug']: p['name'] for p in plans()}
    ad = text('aws', 'lambdas', 'justhodl-provider-series', 'source', 'adapters.py')
    block = re.search(r'NATSTATS = \{\n(.*?)\n\}', ad, re.S).group(1)
    assert dict((json.loads(a), json.loads(b)) for a, b in re.findall(r'^    ("[^"]+"): (".*"),$', block, re.M)) == names
    spec = importlib.util.spec_from_file_location('lib_core_ns', os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-data-library', 'source', 'lib_core.py'))
    lib = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lib)
    for p in plans():
        assert lib.NAMES[p['slug']] == p['name']
        assert lib.GROUP_OF[p['slug']] == p['group']


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-national-stats', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-national-stats')
