"""World Bank and IMF data on a map (Khalid, 2026-11-29: "pick any indicator ... and see the world", data.html).

The engine cuts one document per indicator out of the files the two banks keep; it asks no provider.  The page reads
those documents through the shared map kit.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-world-data')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_engine_reads_the_banks_and_asks_no_one():
    src = text('aws', 'lambdas', 'justhodl-world-data', 'source', 'lambda_function.py') + text('aws', 'lambdas', 'justhodl-world-data', 'source', 'wd_build.py')
    for word in ('urllib', 'http://', 'https://', 'socket', '.invoke(', 'put_events', 'CONTACT'):
        assert word not in src, word
    assert 'WB_BANK = "data/warm/worldbank-full/"' in src and 'IMF_FILE = "data/warm/imf-full/src/WEO.xml.gz"' in src and 'OUT = "data/world-data/"' in src
    assert 'STATE_KEY = OUT + "_state/converted.json.gz"' in src, 'the ledger is not a document the site hands out'
    assert 'nothing is published' in src and src.count('s3.put_object(') == 2
    assert 'if changed:' in src and '(st["wb"].get(c) or {}).get("sha") != v.get("sha")' in src, 'only what a bank changed is converted'
    # the banks themselves are not touched: the engine never writes under their folders
    assert 'Key=WB_BANK' not in src.replace('Key="%ssrc/%s.zip" % (WB_BANK', '') and 'put_object(Bucket=S3_BUCKET, Key=IMF_FILE' not in src


def test_config_and_schedule_once_a_day_after_the_world_bank_bank():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-world-data', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256 and cfg['timeout'] == 900
    assert sch['schedule_name'] == 'justhodl-world-data-daily' and sch['cron'] == 'cron(40 4 * * ? *)' and sch['timezone'] == 'UTC'
    manifest = json.loads(text('config', 'schedule-manifest.json'))
    by = {e['name']: e for e in manifest['schedules']}
    mine = by[sch['schedule_name']]
    assert mine['expr'] == sch['cron'] and mine['targets'][0]['arn'].endswith(':function:justhodl-world-data')
    bank = json.loads(text('aws', 'lambdas', 'justhodl-worldbank-full', 'config.json'))
    assert by['justhodl-worldbank-full-2h']['expr'] == 'cron(20 3 * * ? *)' and 3 * 60 + 20 + bank['timeout'] / 60.0 < 4 * 60 + 40, 'the bank has finished before this engine reads its state'
    budget = int(re.search(r'WORKERS, BUDGET_S, MIN_BANK, MIN_PLACES = \d+, (\d+),', text('aws', 'lambdas', 'justhodl-world-data', 'source', 'lambda_function.py')).group(1))
    assert budget + 200 < cfg['timeout'], 'the run stops converting in time to write its index'


def test_the_imf_names_and_the_short_list():
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    import wd_build as B
    assert len(B.IMF_NAMES) == 44 and B.IMF_NAMES['GGXWDG_NGDP'] == 'General government gross debt (percent of GDP)' and B.IMF_NAMES['PCPIPCH'] == 'Inflation, average consumer prices (percent change)'
    assert B.IMF_GROUPS['G001'] == 'World' and B.IMF_RECODE == {'KOS': 'XKX', 'WBG': 'PSE'}
    ids = [(g[1], i) for g in B.FEATURED for i in g[2]]
    assert len(ids) == len(set(ids)) >= 45 and all(src in ('wb', 'imf') for src, _ in ids)
    assert all(i in B.IMF_NAMES for src, i in ids if src == 'imf')
    for want in ('FP.CPI.TOTL.ZG', 'GC.DOD.TOTL.GD.ZS', 'FI.RES.TOTL.CD', 'BN.CAB.XOKA.GD.ZS'):      # his four: inflation, debt to GDP, reserves, current account
        assert ('wb', want) in ids, want
    for want in ('PCPIPCH', 'GGXWDG_NGDP', 'BCA_NGDPD'):
        assert ('imf', want) in ids, want


def test_page_reads_what_the_engine_writes():
    desks, build, handler, page = text('jh-world-map-desks.js'), text('aws', 'lambdas', 'justhodl-world-data', 'source', 'wd_build.py'), text('aws', 'lambdas', 'justhodl-world-data', 'source', 'lambda_function.py'), text('data.html')
    assert 'var WD = "data/world-data/"' in desks and 'DESKS.worlddata = { docs: [WD + "index.json"], start: worldStart' in desks
    for field in ('doc.periods', 'doc.rows', 'doc.others', 'doc.names', 'doc.projection_from', 'doc.updated', 'doc.freq', 'doc.note', 'doc.org', 'doc.database', 'idx.featured', 'idx.places', 'idx.list', 'idx.counts'):
        assert field in desks, field
    for key in ('"periods": periods', '"rows": rows', '"others": others', '"names": names', '"projection_from":', '"updated":', '"freq":', '"note":', '"org":', '"database":'):
        assert key in build, key
    for key in ('"featured": B.featured(rows)', '"places": places', '"list": {"key": LIST_KEY', '"counts": {"indicators": len(rows)'):
        assert key in handler, key
    assert 'INDEX_COLS = ["src", "id", "name", "freq", "first", "last", "economies", "best", "best_period", "file"]' in build
    for use in ('r[0]', 'r[1]', 'r[2]', 'r[3]', 'r[4]', 'r[5]', 'r[6]', 'r[9]'):
        assert use in desks, use
    assert page.count('data-jwm-desk="worlddata"') == 1 and page.index('<h1>DATA</h1>') < page.index('data-jwm-desk="worlddata"') < page.index('id="g"')
    assert page.count('/jh-world-map.js?v=') == 1 and page.index('/jh-world-map.js?v=') < page.index('/jh-world-map-desks.js?v=')
    # every page that carries the map asks for the same copy of its two scripts
    tags = set()
    for name in ('data.html', 'global-cycle.html', 'global-recession.html', 'global-flow-desk.html', 'capital-inflows.html', 'port-cargo.html', 'physical-trade.html', 'geo-risk.html', 'bis-crossborder.html', 'eurodollar.html', 'global-macro.html'):
        html = text(name)
        i = html.index('/jh-world-map.js?v=') + len('/jh-world-map.js?v=')
        j = html.index('/jh-world-map-desks.js?v=') + len('/jh-world-map-desks.js?v=')
        tags.add((html[i:i + 9], html[j:j + 9]))
    assert len(tags) == 1 and len(set(next(iter(tags)))) == 1, tags
