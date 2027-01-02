"""Emerging and frontier market baskets (Khalid, 2026-12-23: "Add metrics to gauge emerging markets currencies as a basket and
emerging markets bonds as a basket and frontier markets currenciens as a basket and frontier markets bonds as a basket").

justhodl-em-baskets reads the warehouse first, asks a few public sources for the rest, starts nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-em-baskets')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'^\d+ tests passed', run.stdout, re.M), run.stdout[-800:] + run.stderr[-800:]


def test_known_hosts_and_pure_parts():
    code = text(SRC, 'source', 'lambda_function.py').split('"""', 2)[2].split('SOURCES = [')[0]
    assert set(re.findall(r'https?://([^/"\'{?%]+)', code)) <= {'stats.bis.org', 'cdn.bancentral.gov.do', 'api.imf.org', 'query1.finance.yahoo.com', 'justhodl-data-proxy.raafouis.workers.dev'}
    for f in ('eb_core.py', 'eb_bonds.py', 'eb_lists.py', 'eb_holdings.py', 'eb_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random'):
            assert word not in text(SRC, 'source', f), (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in code.lower(), word


def test_downloads_stay_private():
    code = text(SRC, 'source', 'lambda_function.py')
    assert 'BANK = "em-baskets-bank/v1/"' in code                      # outside data/, so no stranger can read the holdings


def test_search_and_chart_know_the_baskets():
    key = re.search(r'LIB = "[^"]*", "[^"]*", "([^"]+)"|DOC, HIST, LIB = "[^"]+", "[^"]+", "([^"]+)"', text(SRC, 'source', 'lambda_function.py'))
    key = key.group(1) or key.group(2)
    assert 'ADAPTERS["embaskets"]' in text('aws', 'lambdas', 'justhodl-provider-series', 'source', 'adapters.py') and key in text('aws', 'lambdas', 'justhodl-provider-series', 'source', 'adapters.py')
    assert text('aws', 'lambdas', 'justhodl-data-library', 'source', 'lib_core.py').count('embaskets') == 2
    assert '"embaskets"' in text('aws', 'lambdas', 'justhodl-search-library', 'source', 'search_core.py')


def test_schedule_matches_the_manifest():
    cfg = json.loads(text(SRC, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    rows = [x for x in json.loads(text('config', 'schedule-manifest.json'))['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-em-baskets')
    assert re.match(r'cron\(\d+ \d+ \* \* \? \*\)$', sch['cron'])      # once a day
