"""The picture part of repo.html (Khalid, 2026-12-24 14:44 UTC, after the auctions engine: "Same for Repo engine enhance it and add
as many visuals as needed")."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
SRC = os.path.join('aws', 'lambdas', 'justhodl-repo-market')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, SRC, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '\nOK' in run.stderr, run.stderr[-1500:]


def test_pure_parts_stay_pure_and_hosts_are_known():
    for f in ('rl_core.py', 'rl_build.py'):
        for word in ('urllib', 'boto3', 'os.environ', 'requests'):
            assert word not in text(SRC, 'source', f), (f, word)
    assert set(re.findall(r'https?://([^/"\'{?%]+)', text(SRC, 'source', 'rl_run.py'))) == {'markets.newyorkfed.org', 'api.stlouisfed.org', 'query1.finance.yahoo.com', 'www.bankofcanada.ca', 'www.bankofengland.co.uk'}


def test_the_page_part_comes_after_the_desk_and_cannot_fail_it():
    code = text(SRC, 'source', 'lambda_function.py')
    a, b = code.index('Bucket=S3_BUCKET, Key=OUT_KEY,'), code.index('lab = rl_run.run(')
    assert a < b and re.search(r'try:\n\s+lab = rl_run\.run\(', code)
    cfg = json.loads(text(SRC, 'config.json'))
    assert cfg['memory'] >= 1024 and cfg['timeout'] >= 300 and cfg['eventbridge_scheduler']['cron'] == 'cron(52 21 * * ? *)'


def test_the_market_dates_are_the_shared_ones():
    code = text(SRC, 'source', 'rl_run.py')
    assert '"data/market-events.json"' in code and 'market_moments' not in code
    assert set(re.findall(r'"([a-z_]+)": "(?:top|tight|dry|shock|known)"', re.search(r'GROUPS = \{.*?\}', code).group(0))) == {'top_ample', 'top_tight', 'shock_tight', 'shock_easy', 'known'}


def test_the_key_never_reaches_a_message():
    code = text(SRC, 'source', 'rl_run.py')
    assert 'raise RuntimeError(url' not in code and 'RuntimeError("HTTP %d" % ex.code)' in code
