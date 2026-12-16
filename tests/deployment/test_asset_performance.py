"""Asset performance heat maps (Khalid, 2026-12-16: "Create an engine that tracks all the different asset class such as
gold, bitcoin, ethereum, sp500, top stocks and etfs performance for the day, week, month, quarter, half year and year.
Make sure you use heatmaps for visuals").

justhodl-asset-performance reads Financial Modeling Prep daily closes and two documents already on the site. It starts
nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-asset-performance')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_fmp():
    src = text('aws', 'lambdas', 'justhodl-asset-performance', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-asset-performance', 'source', 'ap_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'financialmodelingprep.com', 'site.financialmodelingprep.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-asset-performance', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-asset-performance')


def test_every_window_and_sp500_first():
    import importlib.util
    spec = importlib.util.spec_from_file_location('ap_universe_under_test', os.path.join(ENGINE, 'source', 'ap_universe.py'))
    U = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(U)
    assert [k for k, _ in U.WINDOWS][:6] == ['d', 'w', 'm', 'q', 'h', 'y']
    key = U.GROUPS[0]
    assert key['id'] == 'key' and key['rows'][0][0] == '^GSPC'
    names = {s for g in U.GROUPS for s, _, _ in g['rows']}
    for s in ('GCUSD', 'SIUSD', 'BTCUSD', 'ETHUSD', 'CLUSD', 'TLT'):
        assert s in names, s
    ids = [g['id'] for g in U.GROUPS]
    for g in ('stocks', 'etfs', 'crypto', 'metals', 'world', 'sectors', 'bonds', 'fx'):
        assert g in ids, g


def test_reached_from_go_and_the_desktop_heat_maps():
    go = text('jh-chart-bbgo.js')
    assert 'href: "/asset-performance.html"' in go
    reg = json.loads(text('desktop', 'registry.json'))
    blob = json.dumps(reg)
    assert 'page:/asset-performance.html|' in blob
