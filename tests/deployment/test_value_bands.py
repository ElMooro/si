"""Futures curves desk (Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my
system don't have"): Bloomberg's CTM / FWCV / CCRV curves for 24 commodities, roll yield, and a backwardation rule tested on
EIA energy contracts 1983-2024. justhodl-value-bands starts nothing and logs no signal."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-value-bands')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '8 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-value-bands', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-value-bands', 'source', 'vb_build.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'www.sec.gov'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert src.count('put(client, ') == 4 and 'put(client, IDX' in src and 'put(client, DOC' in src and 'put(client, ONE %' in src


def test_rule_was_fixed_before_the_test_years():
    spec = importlib.util.spec_from_file_location('vb_build_for_test', os.path.join(ENGINE, 'source', 'vb_build.py'))
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    assert B.RULE == {'cheap': 0.2, 'dear': 0.8, 'window_months': 120, 'min_months': 36, 'fitted': False}


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-value-bands', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-value-bands')


def test_page_and_menus():
    page = text('value-bands.html')
    assert 'jh-value-bands.js' in page and 'data-jh-own-order' in page
    js = text('jh-value-bands.js')
    assert '/data/value-bands.json' in js and '/data/value-bands/sp500.json' in js and '/data/value-bands/s/' in js
    assert 'id: "VBND"' in text('jh-chart-bbgo.js')
    assert '/value-bands.html' in text('desktop', 'registry.json') and '/value-bands.html' in text('jh-tool-cats.js')
    assert text('jh-tool-cats.js') == text('desktop', 'src', 'shared', 'toolcats.js')
