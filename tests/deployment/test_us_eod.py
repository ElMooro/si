"""The whole US market's end-of-day session from FMP, beside Massive's (Khalid, 2026-11-29: "substitute the data i get from
massive with free data source ( as much as you can) bcs they are about to cancel my account").

justhodl-us-eod keeps FMP's whole-market file of each session, builds the session in the envelope the warehouse's daily
files have, measures it against Massive's own, and writes it at Massive's key only where Massive's file is missing - so
nothing changes while Massive answers, and the day it stops this takes over by itself.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-us-eod')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '10 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_fmp_and_the_symbol_directory_and_never_massive():
    src = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'ue_build.py')
    hosts = set(re.findall(r'https://([a-z0-9.\-]+)', src))
    assert hosts == {'financialmodelingprep.com', 'www.nasdaqtrader.com'}, hosts
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns'):
        assert word not in src, word
    # the key travels in the address and the address is never printed, logged or returned
    assert 'print(url' not in src and 'str(exc)' not in src and src.count('print(') == 1
    assert 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src


def test_it_writes_at_massives_key_only_where_massives_file_is_missing():
    src = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py')
    assert 'MASSIVE = "data/warm/polygon-full/grouped/%s/%s.json.gz"' in src
    # the per-ticker fold reads that folder by the same pattern
    fold = text('aws', 'lambdas', 'justhodl-polygon-eod', 'source', 'lambda_function.py')
    assert 'IN_ROOT + "%s/%s.json.gz" % (ds[:4], ds)' in fold and re.search(r'IN_ROOT\s*=\s*"data/warm/polygon-full/grouped/"', fold)
    assert 'r.get("vw"), r.get("n")' in fold, 'the fold takes the two fields FMP does not carry as optional'
    assert src.count('_put(massive_key') == 1
    assert 'if fill and not massive_there and not _there(massive_key):' in src, 'never over a file that is there'
    assert '"stand-in": "fmp-eod-bulk"' in src and "'stand_in'" not in src
    pure = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'ue_build.py')
    assert 'MIN_ROWS = 8000' in pure and 'MIN_SHARE = 0.85' in pure and '"not_carried": ["vw", "n"]' in pure
    assert 'repeat the session before' in pure and 'six names in ten' in pure, 'a holiday or a repeated file is not a session'


def test_config_and_schedule_once_a_day_between_the_bank_and_the_fold():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-us-eod', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert cfg['timeout'] == 300 and cfg['memory'] == 1024
    assert sch['schedule_name'] == 'justhodl-us-eod-daily' and sch['cron'] == 'cron(44 2 * * ? *)' and sch['timezone'] == 'UTC'
    fold = json.loads(text('aws', 'lambdas', 'justhodl-polygon-eod', 'config.json'))['eventbridge_scheduler']['cron']
    assert fold == 'cron(10 3 * * ? *)', 'the fold runs after it: ' + fold
    src = text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py')
    budget = int(re.search(r'^BUDGET_S = (\d+)', src, re.M).group(1))
    assert budget < cfg['timeout'] and 'MAX_BULK = 3' in src and 'BULK_GAP_S = 61' in src
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == 'justhodl-us-eod-daily']
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['state'] == 'ENABLED'
    assert mine[0]['targets'][0]['arn'].endswith(':function:justhodl-us-eod') and mine[0]['targets'][0]['input'] == '{}'
