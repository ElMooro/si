"""Trade and shipping on a map (Khalid, 2026-11-29: "Ports and chokepoints ... as dots sized by volume and coloured by change").

The engine cuts one small document out of the port-cargo and PortWatch documents; it asks no provider and it changes
neither research engine.  The two pages read that one document through the shared map kit.
"""
import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-trade-map')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '6 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_engine_reads_two_documents_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-trade-map', 'source', 'lambda_function.py') + text('aws', 'lambdas', 'justhodl-trade-map', 'source', 'tm_build.py')
    for word in ('urllib', 'http://', 'https://', 'socket'):
        assert word not in src, word
    assert 'CALLS_KEY = "data/portwatch.json"' in src and 'CARGO_KEY = "data/port-cargo.json"' in src and 'OUT_KEY = "data/trade-map.json"' in src
    assert src.count('s3.put_object(') == 1 and 'if changed:' in src, 'one document, written only when its content changed'
    assert 'nothing is published' in src and 'MIN_PORTS, MIN_COUNTRIES, MIN_STRAITS = 1500, 100, 20' in src
    # it starts no other engine and publishes no event
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns'):
        assert word not in src, word


def test_config_and_schedule_once_a_day_after_both_source_engines():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-trade-map', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert sch['schedule_name'] == 'justhodl-trade-map-daily' and sch['cron'] == 'cron(10 13 * * ? *)' and sch['timezone'] == 'UTC'
    manifest = json.loads(text('config', 'schedule-manifest.json'))
    by = {e['name']: e for e in manifest['schedules']}
    mine = by[sch['schedule_name']]
    assert mine['expr'] == sch['cron'] and mine['targets'][0]['arn'].endswith(':function:justhodl-trade-map')
    assert by['justhodl-portwatch-daily']['expr'] == 'cron(20 11 * * ? *)' and by['justhodl-port-cargo-daily']['expr'] == 'cron(40 12 * * ? *)'
    cargo = json.loads(text('aws', 'lambdas', 'justhodl-port-cargo', 'config.json'))
    assert 12 * 60 + 40 + cargo['timeout'] / 60.0 < 13 * 60 + 10, 'the cargo engine has finished before this one reads its document'


def test_every_chokepoint_the_engine_names_has_a_place():
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    import tm_build as B
    assert len(B.STRAITS) == 28
    for name in ('Suez Canal', 'Panama Canal', 'Strait of Hormuz', 'Bab el-Mandeb Strait', 'Malacca Strait', 'Bosporus Strait', 'Cape of Good Hope', 'Taiwan Strait'):
        lon, lat = B.STRAITS[name]
        assert -180 <= lon <= 180 and -90 <= lat <= 90, name
    # rough sanity: Suez east of Gibraltar, Panama west of both, Hormuz east of Suez, Good Hope in the south
    assert B.STRAITS['Panama Canal'][0] < B.STRAITS['Gibraltar Strait'][0] < B.STRAITS['Suez Canal'][0] < B.STRAITS['Strait of Hormuz'][0] < B.STRAITS['Malacca Strait'][0]
    assert B.STRAITS['Cape of Good Hope'][1] < -30 and B.STRAITS['Magellan Strait'][1] < -50 and B.STRAITS['Bering Strait'][1] > 60


def test_pages_read_what_the_engine_writes():
    desks, build = text('jh-world-map-desks.js'), text('aws', 'lambdas', 'justhodl-trade-map', 'source', 'tm_build.py')
    assert 'DESKS.trade = { docs: ["data/trade-map.json"]' in desks and 'DESKS.physical = { docs: ["data/trade-map.json"]' in desks
    for field in ('doc.cargo', 'doc.calls', 'C.countries', 'C.ports', 'K.chokepoints', 'K.ports', 'doc.notices', 'doc.as_of.cargo', 'doc.as_of.calls_chokepoints', 'C.window', 'C.world', 'x.vs_preceding', 'x.yoy', 'x.prior_year'):
        assert field in desks, field
    for key in ('"cargo": {', '"calls": {', '"countries": countries', '"ports": ports', '"chokepoints": straits', '"notices": notices', '"as_of": {', '"window": window', '"world": {', '"vs_preceding"', '"yoy"', '"prior_year"'):
        assert key in build, key
    assert 'PORT_COLS = ["id", "name", "iso3", "lon", "lat", "exp_now", "exp_before", "exp_pct", "imp_now", "imp_before", "imp_pct", "last"]' in build
    assert 'id: r[0], name: r[1], iso3: r[2], lon: r[3], lat: r[4], export: { now: r[5], before: r[6], pct: r[7] }, import: { now: r[8], before: r[9], pct: r[10] }, last: r[11]' in desks
    for page, desk in (('port-cargo.html', 'trade'), ('physical-trade.html', 'physical')):
        html = text(page)
        assert html.count('data-jwm-desk="%s"' % desk) == 1 and html.index('<section class="note"') < html.index('data-jwm-desk="%s"' % desk) < html.index('<section class="card"')
        assert html.count('/jh-world-map.js?v=') == 1 and html.index('/jh-world-map.js?v=') < html.index('/jh-world-map-desks.js?v=')
