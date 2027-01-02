"""Global Markets 2.0 (Khalid, 2026-11-28: "call it global markets"): the engine, its page and the chart's button hang
together, and what the engines and pages that read the first engine's document rely on is still there."""
import gzip
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENGINE = ROOT / 'aws/lambdas/justhodl-global-markets'
SOURCE = ENGINE / 'source'
MODULES = ('lambda_function.py', 'gm_desk.py', 'gm_warehouse.py', 'gm_math.py', 'gm_leaders.py', 'gm_catalysts.py', 'gm_universe.py', 'gm_legacy.py')


def text(path):
    return (ROOT / path).read_text(encoding='utf-8')


def test_engine_suite_passes_offline():
    run = subprocess.run([sys.executable, str(ENGINE / 'tests/run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-2000:]
    assert '14 tests passed' in run.stdout, run.stdout[-400:]


def test_engine_reads_the_bucket_only_and_keeps_the_first_document():
    assert sorted(p.name for p in SOURCE.glob('*.py')) == sorted(MODULES)
    for name in MODULES:
        src = (SOURCE / name).read_text(encoding='utf-8')
        for word in ('financialmodelingprep', 'polygon.io', 'apikey', 'managed_secret', 'fmp_bankfirst', 'stlouisfed', '\x40'):
            assert word not in src, (name, word)
    handler = (SOURCE / 'lambda_function.py').read_text(encoding='utf-8')
    assert 'OUTPUT_KEY = "data/global-markets.json"' in handler and 'DESK_KEY = "data/global-markets-desk.json"' in handler and 'COUNTRY_ROOT = "data/global-markets/"' in handler
    assert handler.count('urlopen') == 1 and 'api.telegram.org' in handler            # its own alert, the first engine's, word for word
    legacy = (SOURCE / 'gm_legacy.py').read_text(encoding='utf-8')
    for key in ('"generated_at"', '"generated_at_unix"', '"version"', '"source"', '"elapsed_seconds"', '"n_etfs"', '"n_with_data"', '"n_with_err"', '"by_sym"', '"composite"',
                '"composite_regime"', '"composite_signal"', '"regime_changed_from_prior"', '"history_60d"'):
        assert key in legacy, key
    # the engines and pages that read data/global-markets.json read these fields of it
    for reader, fields in (('aws/lambdas/justhodl-regime-composite/source/lambda_function.py', ('global-markets.json',)),
                           ('aws/lambdas/justhodl-morning-intelligence/source/lambda_function.py', ('global-markets.json',)),
                           ('global-macro.html', ('global-markets.json',))):
        src = text(reader)
        for f in fields:
            assert f in src, (reader, f)
    sys.path.insert(0, str(SOURCE))
    try:
        import gm_universe as U
    finally:
        sys.path.remove(str(SOURCE))
    assert len(U.COUNTRIES) >= 50 and len(U.LEGACY) == 15
    funds = {c['fund'] for c in U.COUNTRIES if c['fund']}
    assert {'EWJ', 'EWG', 'EWU', 'MCHI', 'INDA', 'EWZ', 'EWY', 'EWA'} <= funds


def test_config_and_schedule_declare_one_run_a_day_after_the_banks():
    cfg = json.loads(text('aws/lambdas/justhodl-global-markets/config.json'))
    assert cfg['memory'] == 1024 and cfg['timeout'] == 300 and len(cfg['description']) <= 256
    assert cfg['schedule']['scheduler_name'] == 'global-markets-sched' and cfg['schedule']['cron'] == 'cron(46 23 ? * * *)'
    manifest = json.loads(text('config/schedule-manifest.json'))
    mine = [e for sec in ('rules', 'schedules') for e in manifest[sec] if any('function:justhodl-global-markets' in str(t.get('arn')) and str(t.get('arn')).endswith(':justhodl-global-markets') for t in e.get('targets') or [])]
    assert [(e['name'], e['expr'], e['state']) for e in mine] == [('global-markets-sched', 'cron(46 23 ? * * *)', 'ENABLED')], mine          # once a day, no second trigger
    # the banks it reads are written before it runs: prices 22:40, profiles 23:13, the walker 23:27
    by = {e['name']: e['expr'] for sec in ('rules', 'schedules') for e in manifest[sec]}
    for name, hour, minute in (('justhodl-fmp-bank-daily', 23, 13), ('justhodl-fmp-walker-daily', 23, 27)):
        m = re.match(r'cron\((\d+) (\d+) ', by[name])
        assert m and (int(m.group(2)), int(m.group(1))) == (hour, minute) and (hour, minute) < (23, 46), (name, by[name])


def test_page_chart_button_and_fixture_agree_with_the_engine():
    page, script = text('global-markets.html'), text('jh-global-markets.js')
    assert 'id="gm-host"' in page and '/jh-global-markets.js?v=' in page and 'jh-reskin-skip' in script
    assert 'desk: "data/global-markets-desk.json"' in script and 'country: "data/global-markets/"' in script and 'world: "assets/cds-world.json"' in script
    assert (ROOT / 'assets/cds-world.json').exists()
    engine, rail, chart = text('jh-chart-engine.js'), text('jh-chart-tvrail.js'), text('chart.html')
    assert engine.count("id=btn-gm ") == 1 and "<span class=l>Global markets</span>" in engine and 'window.jhOpenWorkspace("globalmkts")' in engine
    assert rail.count('globalmkts: ["Global markets') == 1 and '"/global-markets.html"],' in rail
    assert chart.count('&gm=20261129') == 2
    fx = json.loads(gzip.decompress((ROOT / 'tests/fixtures/global-markets.json.gz').read_bytes()))
    desk = fx['desk']
    assert desk['schema'] == 'global-markets-desk.v1' and desk['version'] == '2.0.0'
    handler = (SOURCE / 'gm_desk.py').read_text(encoding='utf-8')
    assert 'SCHEMA, COUNTRY_SCHEMA = "global-markets-desk.v1", "global-markets-country.v1"' in handler
    for row in desk['countries']:
        assert set(row) <= {'iso3', 'iso2', 'name', 'region', 'tier', 'ccy', 'stock', 'fx', 'bond', 'cds', 'ciss', 'leaders', 'why', 'sovereign_only'}, sorted(row)
    blob = json.dumps(fx).lower()
    for word in ('"isin', '"cusip', '"figi', 'apikey'):
        assert word not in blob, word
