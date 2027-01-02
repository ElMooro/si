"""Full coin history (Khalid, 2026-12-17: "Why does eth history knly goes back to 2017 ? It should go farther than that.").

ops 10200 found Yahoo, the only older history joined under the bank, starts every older coin on 2017-11-09. justhodl-crypto-deep-history
joins FMP (in the system, paid), Bitfinex (free) and the Coin Metrics bank (free, CC BY-NC, credited) below the bank, each checked to be
the same coin, into data/crypto-deep/<SYM>.json; the data proxy joins that file under Yahoo. It starts nothing and logs no signal."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-crypto-deep-history')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and re.search(r'\d+ tests passed', run.stdout), run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-crypto-deep-history', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-crypto-deep-history', 'source', 'cdh_build.py')
    hosts = set(re.findall(r'https?://([^/"\'{]+)', src))
    assert hosts <= {'financialmodelingprep.com', 'api-pub.bitfinex.com', 'coinmetrics.io'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'CC BY-NC' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-crypto-deep-history', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-crypto-deep-history')


def test_proxy_reads_the_public_file():
    js = text('cloudflare', 'workers', 'justhodl-data-proxy', 'src', 'crypto-deep.js')
    assert '"/data/crypto-deep/"' in js and 'sameCoin("deep"' in js
    assert "from './crypto-deep.js'" in text('cloudflare', 'workers', 'justhodl-data-proxy', 'src', 'index.js')
