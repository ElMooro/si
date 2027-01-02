"""The chart's top market band (Khalid, 2026-12-16 18:02 UTC: "add a small moving band at the top of the chart ...";
18:03 UTC: "Also add to that band top indices such kbw for banks. The indices pumping or dumping the most in pattern
should flash red or green").

justhodl-top-band reads one FMP batch quote (Yahoo for the rest), FRED lines through the site's resolver and documents
other engines already publish, and writes data/top-band.json. It runs in the 5-minute New York session lane and once a
day after the close. It starts nothing and logs no signal. chart.html loads jh-chart-topband.js, which draws the band
above the chart pane."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-top-band')
NAME = 'justhodl-top-band'


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '11 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_starts_nothing_and_asks_only_known_hosts():
    src = text('aws', 'lambdas', NAME, 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', NAME, 'source', 'tb_build.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts <= {'financialmodelingprep.com', 'site.financialmodelingprep.com', 'query1.finance.yahoo.com',
                     'finance.yahoo.com', 'justhodl-data-proxy.raafouis.workers.dev', 'fred.stlouisfed.org', 'justhodl.ai', 'markets.newyorkfed.org', 'www.newyorkfed.org'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests'):
        assert word not in pure, word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    assert 'chain_guard.begin(event, context)' in src
    # it writes only its own two files
    assert set(re.findall(r'(?<!def )put_json\(client, (\w+)', src)) == {'DOC', 'STATE'}


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', NAME, 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:' + NAME)


def test_in_the_five_minute_session_lane():
    fan = json.loads(text('config', 'fanout-manifest.json'))
    lane = json.loads(text('config', 'intraday-lane.json'))
    assert NAME in fan['ticks']['session-5min'] and fan['assignment'][NAME]['ticks'] == ['session-5min']
    assert NAME in fan['intraday_lane_2026_10_21']['members'] and NAME in lane['members']


def test_chart_loads_the_band():
    html = text('chart.html')
    assert re.search(r'<script src="/jh-chart-topband\.js\?v=[^"]+"></script>', html)
    js = text('jh-chart-topband.js')
    assert '/data/top-band.json' in js and 'jhGoSymbol' in js and 'insertBefore(el, stage)' in js
