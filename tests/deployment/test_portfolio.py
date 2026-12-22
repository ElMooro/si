"""The Portfolio engine (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio: which consists of stocks, etfs, crypto i
wanna allocate to my portfolio ... It should run millions of scenarios on the background to give me the best optimized portfolio").

It reads prices, filings and other engines' documents, writes its own documents only, starts nothing, trades nothing, and never holds a
reader's own portfolio: the bucket is readable by anyone, so those stay in the browser or in the signed-in private store."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-portfolio')
FILES = ('index.js', 'build.js', 'model.js', 'company.js', 'jh-portfolio-core.js')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def src(name):
    return text('aws', 'lambdas', 'justhodl-portfolio', 'source', name)


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '26 tests passed of 26' in run.stdout, run.stdout[-1500:] + run.stderr[-800:]


def test_only_the_entry_file_touches_the_outside():
    for name in FILES[1:]:
        for word in ('fetch(', 'aws-sdk', 'process.env', 'child_process', "require('fs')", 'Math.random', 'Date.now'):
            assert word not in src(name), (name, word)
    main = src('index.js')
    assert set(re.findall(r"https?://([^/'\"?) ]+)", main)) == {'financialmodelingprep.com', 'api.stlouisfed.org', 'data.sec.gov', 'www.sec.gov'}
    assert set(re.findall(r'(\w+Command)\(', main)) == {'GetObjectCommand', 'PutObjectCommand', 'GetParameterCommand'}
    for word in ('invoke', 'telegram', 'anthropic', 'openai', 'userdata', 'supabase', 'console.log'):
        assert word not in main.lower(), word


def test_it_writes_only_its_own_documents():
    main = src('index.js')
    assert "MAIN = 'data/portfolio-engine.json', DIR = 'data/portfolio-engine/'" in main
    assert set(re.findall(r"put\(([^,]+),", main)) == {'MAIN', "DIR + 'test.json'", "DIR + 'rows.json'", "DIR + 'weekly.json'", "DIR + 'history.json'", "DIR + '_state.json'", 'key'}, re.findall(r"put\(([^,]+),", main)


def test_errors_never_carry_an_address():
    main = src('index.js')
    assert "throw new Error(label + ': ' + last)" in main and "last = e.name || 'error'" in main


def test_the_page_and_the_engine_share_one_math_file():
    with open(os.path.join(ROOT, 'jh-portfolio-core.js'), 'rb') as a, open(os.path.join(ENGINE, 'source', 'jh-portfolio-core.js'), 'rb') as b:
        assert a.read() == b.read()


def test_schedule_matches_the_manifest_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-portfolio', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    assert cfg['runtime'] == 'nodejs22.x' and cfg['handler'] == 'index.handler'
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] == 'cron(15 6 * * ? *)' and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-portfolio')
