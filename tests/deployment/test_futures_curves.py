"""Futures curves desk (Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my
system don't have"): Bloomberg's CTM / FWCV / CCRV curves for 24 commodities, roll yield, and a backwardation rule tested on
EIA energy contracts 1983-2024. justhodl-futures-curves starts nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-futures-curves')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-futures-curves', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-futures-curves', 'source', 'fc_build.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'query1.finance.yahoo.com', 'finance.yahoo.com', 'api.eia.gov', 'www.eia.gov'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'BANK_EIA = "futures-curves-bank/v1/eia.json.gz"' in src and 'BANK_SNAP = "futures-curves-bank/v1/snaps.json.gz"' in src
    assert 'managed_secret(("EIA_API_KEY",), ("/justhodl/eia/api-key",))' in src


def test_rule_was_fixed_before_the_test_years():
    spec = importlib.util.spec_from_file_location('fc_build_for_test', os.path.join(ENGINE, 'source', 'fc_build.py'))
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    assert B.RULE['fitted'] is False and B.RULE['set_before'] == '2011-01' and B.ROLL_DAY == 24
    assert B.TEST == ('CL', 'HO', 'RB', 'NG') and len(B.ROOTS) == 24


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-futures-curves', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-futures-curves')


def test_page_and_menus():
    page = text('futures-curves.html')
    assert 'jh-futures-curves.js' in page and 'data-jh-own-order' in page
    js = text('jh-futures-curves.js')
    assert '/data/futures-curves.json' in js and '/data/futures-curves/history.json' in js
    assert 'id: "CCRV"' in text('jh-chart-bbgo.js') and 'id: "CTM"' in text('jh-chart-bbgo.js')
    assert '/futures-curves.html' in text('desktop', 'registry.json') and '/futures-curves.html' in text('jh-tool-cats.js')
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js')
