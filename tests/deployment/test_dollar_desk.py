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
MODULES = ('lambda_function.py', 'dw_catalog.py', 'dw_desk.py', 'dw_dollar.py', 'dw_monthly.py', 'dw_universe.py', 'dw_warehouse.py', 'gm_math.py')


def text(path):
    return (ROOT / path).read_text(encoding='utf-8')


def test_engine_suite_passes_offline():
    run = subprocess.run([sys.executable, str(ENGINE / 'tests/run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-2000:]
    assert '22 tests passed' in run.stdout, run.stdout[-400:]


def test_engine_reads_the_bucket_only_and_never_a_provider():
    assert sorted(p.name for p in SOURCE.glob('*.py')) == sorted(MODULES)
    for name in MODULES:
        src = (SOURCE / name).read_text(encoding='utf-8')
        for word in ('financialmodelingprep', 'polygon.io', 'apikey', 'api_key', 'managed_secret', 'stlouisfed', 'urlopen', 'requests', 'telegram', '\x40'):
            if name == 'dw_dollar.py' and word == 'urlopen':
                continue
            assert word not in src, (name, word)
    # 1.1.0: one door out of the bucket, and it is the site's own - the resolver the Dollar desk's cards read their FRED series through
    dollar = (SOURCE / 'dw_dollar.py').read_text(encoding='utf-8')
    assert dollar.count('urlopen(') == 1 and dollar.count('http') == 1 and 'RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id="' in dollar
    assert 'ASK_AGAIN_HOURS = 20' in dollar and 'put_object' not in dollar and 'AGENT = "JustHodlBot/1.0 justhodl-dollar-desk"' in dollar
    assert 'SHORTAGE_KEY = "data/ciss-dollar-shortage.json"' in dollar and 'SWAPS_KEY = "data/warm/nyfed-markets/fxs-history.json.gz"' in dollar and 'HOLDERS_KEY = "data/tic-flows.json"' in dollar
    handler = (SOURCE / 'lambda_function.py').read_text(encoding='utf-8')
    # the keys it writes are literal in the handler (the engine manifest reads them there), and it deletes nothing
    assert 'DESK_KEY = "data/dollar-desk.json"' in handler and 'CURRENCY_ROOT = "data/dollar-desk/"' in handler and 'STATE_KEY = "data/dollar-desk/state.json"' in handler
    assert 'delete_object' not in handler and 'MIN_CURRENCIES = 90' in handler and handler.count('s3.put_object(') == 1
    # the new part is called inside a try and after the thin-bank refusal: it can fail whole without touching the currencies
    assert handler.index('raise RuntimeError("only %d currencies') < handler.index('X.extend(desk, store, now') < handler.index('if event.get("dry_run"):')
    assert 'asking=(not event.get("dry_run")) or bool(event.get("ask"))' in handler and '_put(X.STATE_KEY, dollar_state)' in handler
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
    # one page since 2026-11-29: the map is the first thing inside his desk's own scroll box, his cards under it
    assert 'if (macroBody) macroBody.insertBefore(host, macroBody.firstChild); else content.appendChild(host);' in script
    assert 'macroBody.style.' not in script and 'macroBody.innerHTML' not in script, 'his view is never restyled, hidden or written into'
    assert '#macro-body.dw-has-map>:not(#dw-view){max-width:min(964px,calc(80vw - 36px))' in script, 'his cards keep their width'
    # the page reads what the engine writes: the three blocks of 1.1.0 by name
    dollar = (SOURCE / 'dw_dollar.py').read_text(encoding='utf-8')
    for block in ('desk["fred"]', 'desk["baskets"]', 'desk["shortage"]'):
        assert block in dollar, block
    for field in ('doc.fred', 'doc.baskets', 'doc.shortage', '.swaps', '.holders', '.gauges'):
        assert field in script, field


def _catalog_of_the_page():
    """chart-pro.html's DOLLAR_CATALOG as [(family, [(id, title, units)])], read with a bracket walk that respects strings."""
    import re
    src = text('chart-pro.html')
    k = src.index('[', src.index('DOLLAR_CATALOG = ['))
    depth, j, quote = 0, k, None
    while True:
        ch = src[j]
        if quote:
            if ch == '\\':
                j += 2
                continue
            if ch == quote:
                quote = None
        elif ch in '"\'':
            quote = ch
        elif ch == '[':
            depth += 1
        elif ch == ']':
            depth -= 1
            if depth == 0:
                break
        j += 1
    out = []
    for part in re.split(r'\{\s*cat:\s*"', src[k:j + 1])[1:]:
        out.append((part[:part.index('"')], re.findall(r'\[\s*"([^"]+)"\s*,\s*"((?:[^"\\]|\\.)*)"\s*,\s*"([^"]*)"', part)))
    return out


def test_the_engines_catalog_is_the_desks_card_for_card():
    sys.path.insert(0, str(SOURCE))
    try:
        import importlib
        catalog = importlib.import_module('dw_catalog')
        dollar = importlib.import_module('dw_dollar')
    finally:
        sys.path.remove(str(SOURCE))
    page = _catalog_of_the_page()
    mine = [(name, [tuple(item) for item in items]) for name, items in catalog.CATALOG]
    assert mine == page, 'dw_catalog.CATALOG must equal chart-pro.html DOLLAR_CATALOG: a card added to the desk is added to the engine, title and units included'
    assert sum(len(items) for _, items in page) == 103 and len(page) == 9
    # the cards' arithmetic the engine repeats: the same windows, the same tolerance, the same formula for the rebuilt DXY
    src = text('chart-pro.html')
    assert 'const tolerances = { D: 3, W: 5, M: 16, Q: 45, Y: 95 };' in src and dollar.TOLERANCE == {'D': 3, 'W': 5, 'M': 16, 'Q': 45, 'Y': 95}
    assert 'dxy: { chart: "/chart.html?s=DXY", k: 50.14348112, legs: [["FRED:DEXUSEU", -0.576], ["FRED:DEXJPUS", 0.136], ["FRED:DEXUSUK", -0.119], ["FRED:DEXCAUS", 0.091], ["FRED:DEXSDUS", 0.042], ["FRED:DEXSZUS", 0.036]] }' in src
    assert dollar.CALC_DXY == (50.14348112, (('DEXUSEU', -0.576), ('DEXJPUS', 0.136), ('DEXUSUK', -0.119), ('DEXCAUS', 0.091), ('DEXSDUS', 0.042), ('DEXSZUS', 0.036)))
    assert "if (horizon === 'M') return this.monthsBack(lastTime, 1);" in src and "if (horizon === 'Y') return this.monthsBack(lastTime, 12);" in src
    assert '/data/ciss-dollar-shortage.json' in src and dollar.FLOW == 'flows:ecb-dollar/'
    # the Fed's published weights: 26 currencies adding to 100, seven of them advanced
    assert len(dollar.FED_BROAD) == 26 and abs(sum(w for _, w, _ in dollar.FED_BROAD) - 100.0) < 0.002 and sum(1 for _, _, adv in dollar.FED_BROAD if adv) == 7


def test_the_fixture_is_a_real_run():
    import gzip
    fx = json.loads(gzip.decompress((ROOT / 'tests/fixtures/dollar-desk.json.gz').read_bytes()))
    desk = fx['desk']
    assert desk['schema'] == 'dollar-desk.v1' and desk['version'] == '1.2.0' and len(desk['countries']) == 184 and desk['counts']['currencies'] >= 115
    assert desk['fred']['cards'] == 103 and not desk['fred']['missing'] and len(desk['shortage']['gauges']['measures']) == 15 and len(desk['shortage']['swaps']['banks']) >= 10
    assert len(desk['shortage']['holders']['rows']) >= 20 and set(desk['baskets']) == {'dxy', 'broad', 'afe', 'eme', 'major', 'oitp', 'broad_goods', 'g10'}
    assert set(fx['currencies']) == {'BYN', 'JPY', 'USD'} and fx['currencies']['JPY']['schema'] == 'dollar-desk-currency.v1'
    # 1.2.0: the currencies no price bank quotes, from the BIS's month-ends - drawn, or blank with a reason
    monthly = [r for r in desk['currencies'] if r.get('monthly')]
    none = [c for c in desk['countries'] if c['how'] == 'none']
    assert len(monthly) == desk['counts']['currencies_monthly'] >= 7 and len(none) == 16 and all(bool(c.get('monthly')) != bool(c.get('why_blank')) for c in none)
    assert all('1W' not in r['usd']['chg'] and '1D' not in r['usd']['chg'] and 1 <= r['lag_months'] <= 6 for r in monthly) and fx['currencies']['BYN']['monthly_only'] is True
    assert '\x40' not in json.dumps(fx)
