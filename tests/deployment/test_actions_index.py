"""A ticker's dividends and splits for the stand-in (Khalid, 2026-12-01: "Keep finishing the work to cover all massive").

The warehouse holds Massive's dividends and splits by month; engines ask by ticker.  justhodl-actions-index builds one
document a listed ticker on the stand-in's shelf (data/warm/massive-standin/dividends|splits/<T>.json.gz), which
aws/shared/massive_standin.py 1.1.0 answers from.  It reads the bucket only and starts nothing.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-actions-index')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '13 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_bucket_only_and_never_deletes():
    src = text('aws', 'lambdas', 'justhodl-actions-index', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-actions-index', 'source', 'ai_build.py')
    assert re.findall(r'https?://', src) == [] and 'urllib' not in src and 'managed_secret' not in src, 'no provider is asked and no key is read'
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'delete_object', 'delete_objects'):
        assert word not in src, word
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    assert src.count('print(') == 1 and '\x40' not in src and '\x40' not in pure


def test_it_writes_where_and_what_the_stand_in_reads():
    src = text('aws', 'lambdas', 'justhodl-actions-index', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-actions-index', 'source', 'ai_build.py')
    stand_in = text('aws', 'shared', 'massive_standin.py')
    assert 'SHELF = "data/warm/massive-standin/"' in src and 'SHELF_ROOT = "data/warm/massive-standin/"' in stand_in
    assert '_put("%s%s/%s.json.gz" % (SHELF, what, t), B.encode(docs[t]))' in src
    assert '_object("%s%s/%s.json.gz" % (SHELF_ROOT, what, ticker))' in stand_in
    assert 'doc.get("ticker") != ticker or doc.get("complete") is not True or not isinstance(doc.get("results"), list)' in stand_in
    assert 'return {"ticker": ticker, "complete": True, "results": rows, "sources": sources}' in pure
    assert 'DATE = {"dividends": "ex_dividend_date", "splits": "execution_date"}' in pure and 'ACTION_DATE = {"dividends": "ex_dividend_date", "splits": "execution_date"}' in stand_in
    assert 'BANK = "data/warm/polygon-bank/"' in src and 'FMP_BANK = "data/warm/fmp/"' in src
    assert 'if account["frozen"] and newest_day:' in src, "FMP's months are read only once Massive has stopped feeding the bank"


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-actions-index', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert cfg['timeout'] == 600 and cfg['memory'] == 2048 and len(sch['description']) <= 256
    assert sch['schedule_name'] == 'justhodl-actions-index-daily' and sch['cron'] == 'cron(40 3 * * ? *)' and sch['timezone'] == 'UTC'
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == 'justhodl-actions-index-daily']
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['state'] == 'ENABLED'
    assert mine[0]['targets'][0]['arn'].endswith(':function:justhodl-actions-index') and mine[0]['targets'][0]['input'] == '{}'


if __name__ == '__main__':
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_') and callable(v)]
    for fn in tests:
        fn()
    print('%d tests passed' % len(tests))
