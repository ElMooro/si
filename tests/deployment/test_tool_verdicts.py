"""Proven tools first (Khalid, 2026-12-21 22:02 UTC, "Build all three": tools whose tests showed an edge first, the ones that showed
none in a reference group).

justhodl-tool-verdicts reads the tools' own published records, starts nothing, sends nothing and writes one document."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-tool-verdicts')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0 and '8 tests passed of 8' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_reads_only_the_bucket_and_writes_one_document():
    src = text('aws', 'lambdas', 'justhodl-tool-verdicts', 'source', 'lambda_function.py')
    assert not re.findall(r'https?://', src)
    assert re.findall(r'put_object\(Bucket=BUCKET, Key=(\w+)', src) == ['DOC'] and 'DOC = "data/tool-verdicts.json"' in src
    core = text('aws', 'lambdas', 'justhodl-tool-verdicts', 'source', 'tv_core.py')
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'datetime.now', 'open('):
        assert word not in core, word
    for word in ('.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower() + core.lower(), word
    assert 'wsts' not in core.lower()


def test_studies_say_what_the_chart_modules_say():
    sys.path.insert(0, os.path.join(ENGINE, 'source'))
    try:
        import tv_studies
    finally:
        sys.path.pop(0)
    assert len(tv_studies.STUDIES) == 11
    for s in tv_studies.STUDIES:
        assert s['proof'] in text(s['module']), s['id']


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-tool-verdicts', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-tool-verdicts')
