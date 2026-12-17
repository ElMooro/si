"""justhodl-event-desk (Khalid, 2026-12-17 05:06 UTC: "I like these build all of them", items 8 and 9 of the list: event-driven desk
with merger arbitrage odds, index addition candidates, spin-offs, activist stakes; pairs and baskets scanner).
Starts nothing and logs no signal."""
import json
from pathlib import Path
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-event-desk')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'1[5-9] tests passed', run.stdout), run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-event-desk', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-event-desk', 'source', 'ed_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'www.sec.gov','financialmodelingprep.com','site.financialmodelingprep.com','justhodl.ai'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-event-desk', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-event-desk')


def test_page_go_and_desktop_entries():
    root = Path(__file__).resolve().parents[2]
    html = (root / "event-desk.html").read_text()
    js = (root / "jh-event-desk.js").read_text()
    assert 'data-jh-own-order="1"' in html and "/jh-event-desk.js" in html
    assert "data/event-desk.json" in js and "data-ed-ready" in js and "estimate" in js
    go = (root / "jh-chart-bbgo.js").read_text()
    for k in ("EVDK", "MRGO", "IDXA"):
        assert 'id: "%s"' % k in go
    assert "page:/event-desk.html|" in (root / "desktop" / "registry.json").read_text()
    assert "19j-event-desk" in (root / "desktop" / "e2e" / "app.e2e.mjs").read_text()
