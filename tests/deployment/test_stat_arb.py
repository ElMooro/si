"""justhodl-stat-arb (Khalid, 2026-12-17 05:06 UTC: "I like these build all of them", items 8 and 9 of the list: event-driven desk
with merger arbitrage odds, index addition candidates, spin-offs, activist stakes; pairs and baskets scanner).
Starts nothing and logs no signal."""
import json
from pathlib import Path
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-stat-arb')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'1[2-9] tests passed', run.stdout), run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-stat-arb', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-stat-arb', 'source', 'sa_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'financialmodelingprep.com','site.financialmodelingprep.com'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-stat-arb', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-stat-arb')


def test_page_go_and_desktop_entries():
    root = Path(__file__).resolve().parents[2]
    html = (root / "stat-arb.html").read_text()
    js = (root / "jh-stat-arb.js").read_text()
    assert 'data-jh-own-order="1"' in html and "/jh-stat-arb.js" in html
    assert "data/stat-arb.json" in js and "data/stat-arb/p/" in js and "data-sa-ready" in js
    go = (root / "jh-chart-bbgo.js").read_text()
    assert 'id: "SARB"' in go and 'href: "/stat-arb.html"' in go and 'id: "ZMAP"' in go
    reg = (root / "desktop" / "registry.json").read_text()
    assert reg.count("page:/stat-arb.html|") == 2
    assert "19i-stat-arb" in (root / "desktop" / "e2e" / "app.e2e.mjs").read_text()
