"""Capital inflows by country (Khalid, 2026-11-29: the world map on capital-inflows.html).

The engine reads the Treasury file the capital-inflows research engine keeps; it asks no provider.  Its table of place
names is the map kit's own table, so a country the page can draw is a country the engine can name.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-capital-inflows-countries')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '8 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_engine_reads_the_kept_file_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-capital-inflows-countries', 'source', 'lambda_function.py') + text('aws', 'lambdas', 'justhodl-capital-inflows-countries', 'source', 'cc_build.py')
    for word in ('urllib', 'http://', 'https://', 'socket'):
        assert word not in src, word
    assert 'RESEARCH_KEY = "data/capital-inflows.json"' in src and 'EVIDENCE_ROOT = "data/evidence/tic/"' in src and 'OUT_KEY = "data/capital-inflows-countries.json"' in src
    assert src.count('s3.put_object(') == 1, 'one document, written only when the Treasury file changed'
    assert 'nothing is published' in src and 'grand_total_matches_research' in src
    # the research engine itself is not touched by this desk
    research = text('aws', 'lambdas', 'justhodl-capital-inflows', 'source', 'tic_original.py')
    assert "CSLT_URL='https://ticdata.treasury.gov/resource-center/data-chart-center/tic/Documents/cslt.zip'" in research


def test_config_and_schedule():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-capital-inflows-countries', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert sch['schedule_name'] == 'justhodl-capital-inflows-countries-daily' and sch['cron'] == 'cron(41 23 * * ? *)' and sch['timezone'] == 'UTC'
    manifest = json.loads(text('config', 'schedule-manifest.json'))
    mine = [e for e in manifest['schedules'] if e['name'] == sch['schedule_name']]
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['targets'][0]['arn'].endswith(':function:justhodl-capital-inflows-countries')
    # once a day, after the research engine's own run
    research = json.loads(text('aws', 'lambdas', 'justhodl-capital-inflows', 'config.json'))
    assert research['schedule']['cron'] == 'cron(20 23 * * ? *)'


def test_place_names_are_the_map_kits():
    kit = text('jh-world-map.js')
    table = json.loads(re.search(r'var C = (\{.*?\});\n', kit, re.S).group(1))
    alias = json.loads(re.search(r'var ALIAS = (\{.*?\});', kit, re.S).group(1))
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    import cc_places as P
    want = {P.plain(v[0]): k for k, v in table.items()}
    want.update(alias)
    assert P.NAMES == want, 'regenerate cc_places.py from the kit: %s' % sorted(set(want.items()) ^ set(P.NAMES.items()))[:6]
    for name, iso in (('China, Mainland', 'CHN'), ('Korea, South', 'KOR'), ('Cayman Islands', 'CYM'), ('Czech Republic', 'CZE'), ('Congo Kinshasa', 'COD'), ('Curacao', 'CUW')):
        assert P.iso3(name) == iso, name
    for name in ('Total Europe', 'Euro Area', 'All Countries', 'Caribbean Banking Centers', 'Other Asia'):
        assert P.iso3(name) is None, name


def test_page_reads_what_the_engine_writes():
    desks, page = text('jh-world-map-desks.js'), text('capital-inflows.html')
    assert 'DESKS.capital = { docs: ["data/capital-inflows-countries.json"]' in desks
    for field in ('doc.countries', 'c.flows[key]', 'c.holdings[key]', 'doc.groups', 'doc.months', 'doc.as_of', 'grand_total_matches_research', 'c.hist.f_total'):
        assert field.replace('c.flows[key]', '.flows[key]').replace('c.holdings[key]', '.holdings[key]') in desks, field
    build = text('aws', 'lambdas', 'justhodl-capital-inflows-countries', 'source', 'cc_build.py')
    for key in ('"countries": countries', '"groups": groups', '"months": months', '"as_of": newest', '"grand_total_matches_research": matches', '"flows": {k: flow_stats', '"holdings": {k: level_stats'):
        assert key in build, key
    assert page.count('data-jwm-desk="capital"') == 1 and page.index('</header>') < page.index('data-jwm-desk="capital"') < page.index('id="jh-tearsheet"')
    assert page.count('/jh-world-map.js?v=') == 1 and page.index('/jh-world-map.js?v=') < page.index('/jh-world-map-desks.js?v=')

