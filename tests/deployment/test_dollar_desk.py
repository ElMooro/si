"""The Dollar desk's own engine (Khalid, 2026-11-29: "track how is every country worldwide doing against the dollar and
gold ... this is should be under my dollar dxy icon and engine"): justhodl-dollar-desk reads the price bank only, its
arithmetic is the Global Markets engine's, and its schedule is declared."""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENGINE = ROOT / 'aws/lambdas/justhodl-dollar-desk'
SOURCE = ENGINE / 'source'
MODULES = ('lambda_function.py', 'dw_desk.py', 'dw_universe.py', 'dw_warehouse.py', 'gm_math.py')


def text(path):
    return (ROOT / path).read_text(encoding='utf-8')


def test_engine_suite_passes_offline():
    run = subprocess.run([sys.executable, str(ENGINE / 'tests/run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-2000:]
    assert '12 tests passed' in run.stdout, run.stdout[-400:]


def test_engine_reads_the_bucket_only_and_never_a_provider():
    assert sorted(p.name for p in SOURCE.glob('*.py')) == sorted(MODULES)
    for name in MODULES:
        src = (SOURCE / name).read_text(encoding='utf-8')
        for word in ('financialmodelingprep', 'polygon.io', 'apikey', 'api_key', 'managed_secret', 'stlouisfed', 'urlopen', 'requests', 'telegram', '\x40'):
            assert word not in src, (name, word)
    handler = (SOURCE / 'lambda_function.py').read_text(encoding='utf-8')
    # the keys it writes are literal in the handler (the engine manifest reads them there), and it deletes nothing
    assert 'DESK_KEY = "data/dollar-desk.json"' in handler and 'CURRENCY_ROOT = "data/dollar-desk/"' in handler and 'STATE_KEY = "data/dollar-desk/state.json"' in handler
    assert 'delete_object' not in handler and 'MIN_CURRENCIES = 90' in handler and handler.count('s3.put_object(') == 1
    assert 'if event.get("dry_run"):' in handler and handler.index('if event.get("dry_run"):') < handler.index('_put(CURRENCY_ROOT')
    warehouse = (SOURCE / 'dw_warehouse.py').read_text(encoding='utf-8')
    assert 'FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"' in warehouse and 'put_object' not in warehouse


def test_its_arithmetic_is_the_global_markets_engines_byte_for_byte():
    mine = (SOURCE / 'gm_math.py').read_bytes()
    theirs = (ROOT / 'aws/lambdas/justhodl-global-markets/source/gm_math.py').read_bytes()
    assert mine == theirs, 'gm_math.py is one module kept in two engines: a window means the same day on both desks; change both together'


def test_config_and_schedule_are_declared_once_a_day():
    cfg = json.loads(text('aws/lambdas/justhodl-dollar-desk/config.json'))
    assert cfg['runtime'] == 'python3.12' and cfg['memory'] == 1024 and cfg['timeout'] == 300 and cfg['handler'] == 'lambda_function.lambda_handler'
    assert len(cfg['description']) <= 256 and cfg['env'] == {'S3_BUCKET': 'justhodl-dashboard-live'}
    sched = cfg['eventbridge_scheduler']
    assert sched['schedule_name'] == 'justhodl-dollar-desk-daily' and sched['cron'] == 'cron(52 23 * * ? *)' and sched['timezone'] == 'UTC'
    manifest = json.loads(text('config/schedule-manifest.json'))
    mine = [e for sec in ('rules', 'schedules') for e in manifest[sec] if any('function:justhodl-dollar-desk' in (t.get('arn') or '') for t in e.get('targets') or [])]
    assert len(mine) == 1, 'one schedule and no other starts this engine: at most one run in 24 hours'
    assert mine[0]['name'] == sched['schedule_name'] and mine[0]['expr'] == sched['cron'] and mine[0]['state'] == 'ENABLED' and mine[0]['kind'] == 'scheduler'
    # after the price bank has written the day's currency and gold closes (about 22:45 UTC), and not on the minute another desk runs
    assert 'cron(46 23' not in sched['cron']


def test_the_universe_is_the_maps():
    sys.path.insert(0, str(SOURCE))
    try:
        import dw_universe as U
    finally:
        sys.path.remove(str(SOURCE))
    world = json.loads(text('assets/cds-world.json'))
    drawn = {c[0] for c in U.COUNTRIES if not c[6]}
    assert drawn == set(world['paths']), sorted(drawn ^ set(world['paths']))[:10]
    assert all(c[6] for c in U.COUNTRIES if c[0] not in world['paths'])
    assert len(U.COUNTRIES) == 184 and len(U.currencies()) >= 120


def test_the_map_is_added_to_the_dollar_desk_and_only_there():
    page, script, gen = text('dollar-indexes.html'), text('jh-dollar-map.js'), text('scripts/build_workspaces.py')
    assert page.count('<script src="/jh-dollar-map.js?v=') == 1 and 'JHDollarMap.mount(window)' in page and "JH_WS.boot('dollar')" in page
    assert page.index('/assets/jh-workspaces.js') < page.index('/jh-dollar-map.js') < page.index("JH_WS.boot('dollar')") < page.index('JHDollarMap.mount(window)')
    for other in ('securities-held-outright.html', 'ice-bofa-indices.html', 'macro-economic-data.html', 'inflows-outflows.html', 'universe-heatmap.html'):
        assert 'jh-dollar-map' not in text(other), other
    assert 'EXTRA = {"dollar": (' in gen and 'generated by scripts/build_workspaces.py' in page
    # the keys the page reads are the keys the engine writes
    handler = (SOURCE / 'lambda_function.py').read_text(encoding='utf-8')
    assert 'desk: "data/dollar-desk.json"' in script and 'ccy: "data/dollar-desk/"' in script and 'DESK_KEY = "data/dollar-desk.json"' in handler
    assert 'jh-reskin-skip' in script and 'JHDollarMap' in script
    # his desk stays the view the page opens on
    assert 'S.sel ? "map" : "indexes"' in script


def test_the_fixture_is_a_real_run():
    import gzip
    fx = json.loads(gzip.decompress((ROOT / 'tests/fixtures/dollar-desk.json.gz').read_bytes()))
    desk = fx['desk']
    assert desk['schema'] == 'dollar-desk.v1' and desk['version'] == '1.0.0' and len(desk['countries']) == 184 and desk['counts']['currencies'] >= 115
    assert set(fx['currencies']) == {'JPY', 'USD'} and fx['currencies']['JPY']['schema'] == 'dollar-desk-currency.v1'
    assert '\x40' not in json.dumps(fx)
