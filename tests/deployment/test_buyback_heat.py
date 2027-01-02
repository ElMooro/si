"""Buyback heat maps (Khalid, 2026-12-16: "Buyback accounting research needs a heatmap").

justhodl-buyback-heat reads the site's own documents (S&P 500 market map, share flows desk, buyback engine, SEC filings
bank), Financial Modeling Prep yearly statements and one Fed Z.1 series from FRED. It starts nothing and logs no
signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-buyback-heat')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '9 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_fmp_and_fred():
    src = text('aws', 'lambdas', 'justhodl-buyback-heat', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-buyback-heat', 'source', 'bh_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'api.stlouisfed.org',
                     'fred.stlouisfed.org', 'www.sec.gov'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'BANK = "buyback-heat-bank/"' in src      # FMP rows stay private (not under data/)
    assert 'sec-ratios' not in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-buyback-heat', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-buyback-heat')


def test_page_and_desktop_menu():
    page = text('buybacks.html')
    assert 'jh-buyback-heat.js' in page and 'id="bh"' in page
    assert 'mode:"buyback"' in page                     # the research table stays
    blob = json.dumps(json.loads(text('desktop', 'registry.json')))
    assert 'page:/buybacks.html|' in blob
