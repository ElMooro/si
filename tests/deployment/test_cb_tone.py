"""Central bank tone (Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg"):
every central banker's speech the BIS republished since 1996, scored by JustHodl's own word lists; text never kept or shown."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-cb-tone')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and 'ok 5 tests' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_only_the_bank_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-cb-tone', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-cb-tone', 'source', 'ct_build.py')
    assert {u.rstrip('.') for u in re.findall(r'https://[a-z0-9.\-]+', src)} <= {'https://data.bis.org', 'https://www.bis.org'} and 'noncommercial' in src and 'never stored' in src
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'random', 'datetime.now'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-cb-tone', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-cb-tone')


def test_page_reads_the_engine():
    src = text('aws', 'lambdas', 'justhodl-cb-tone', 'source', 'lambda_function.py')
    # the document and the bank keep counts, scores, dates, speakers, titles and links, never the speech text
    assert '"text"' not in text('aws', 'lambdas', 'justhodl-cb-tone', 'source', 'ct_build.py').split('def score_rows')[1].split('return out')[0].split('out.append')[1]
    if os.path.exists(os.path.join(ROOT, 'cb-tone.html')):
        page = text('cb-tone.html')
        js = text('jh-cb-tone.js')
        assert 'justhodl-cb-tone' in page and '/data/cb-tone.json' in js and 'Bank for International Settlements' in page
