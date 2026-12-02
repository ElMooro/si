"""The list of listings and a ticker's details, kept fresh for the stand-in (Khalid, 2026-12-02: "Ticker lists, company
details ... Building their refreshers is next. there has to be either free sources and cheap sources to get these").

The stand-in for Massive answers /v3/reference/tickers and /v3/reference/tickers/<T> from copies that stop being
refreshed the day Massive ends.  justhodl-reference-shelf keeps both on the stand-in's shelf from what the warehouse
already holds for free: Nasdaq Trader's directory, companies' filings with the SEC, the funds' ledger.  It reads the
bucket only, keeps no identifier, and starts nothing.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-reference-shelf')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '19 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_reads_the_bucket_only_and_never_deletes():
    src = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'rs_build.py')
    assert '://' not in src and 'urllib' not in src and 'managed_secret' not in src, 'no provider is asked and no key is read'
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'delete_object', 'delete_objects'):
        assert word not in src, word
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    assert src.count('print(') == 1 and '\x40' not in src and '\x40' not in pure


def test_it_writes_where_and_what_the_stand_in_reads():
    src = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'rs_build.py')
    stand_in = text('aws', 'shared', 'massive_standin.py')
    index = text('aws', 'lambdas', 'justhodl-actions-index', 'source', 'lambda_function.py')
    assert 'SHELF = "data/warm/massive-standin/"' in src and 'SHELF_ROOT = "data/warm/massive-standin/"' in stand_in
    assert 'LIST = "tickers-stocks-active/latest.json.gz"' in src and '"stocks": "tickers-stocks-active"' in stand_in
    assert '_kept(LISTS[q["market"]], "latest", now, REFERENCE_STALE_DAYS)' in stand_in and '_kept("ticker-details", ticker, now, REFERENCE_STALE_DAYS)' in stand_in
    assert '_put("%sticker-details/%s.json.gz" % (SHELF, t), B.encode(docs[t]))' in src
    assert 'return {"results": res, "status": "OK", "request_id": "stand-in", "kept": kept}' in pure and 'if not isinstance(res, dict) or res.get("ticker") != ticker:' in stand_in
    assert 'LISTS = (SHELF + "tickers-stocks-active/latest.json.gz", BANK + "tickers-stocks-active/latest.json.gz")' in index, "the dividends-and-splits index takes the shelf's list first"
    stale = int(re.search(r'^REFERENCE_STALE_DAYS = (\d+)', stand_in, re.M).group(1))
    assert int(re.search(r'^REWRITE_DAYS = (\d+)', pure, re.M).group(1)) < stale, 'a document is written again before the stand-in would refuse it for its age'


def test_free_sources_and_no_identifier():
    src = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'rs_build.py')
    assert 'DIRECTORY = "data/warm/us-eod/universe/latest.txt.gz"' in src and 'SEC = "data/xbrl-fundamentals/"' in src and 'LEDGER = "data/warm/etf-assets/ledger.json.gz"' in src
    assert 'UNIVERSE = ROOT + "universe/latest.txt.gz"' in text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py'), 'justhodl-us-eod keeps the directory this engine reads'
    assert 'IDENTIFIERS = ("cik", "composite_figi", "share_class_figi", "figi", "cusip", "isin", "lei", "sedol")' in pure
    assert pure.count('plain(') >= 5, 'every row and document passes through plain() before it is kept'
    assert 'if abs(value / cur[field] - 1) <= STEP:' in pure and 'STEP = 0.10' in pure, 'a newer count replaces the kept one only when it is the same count, moved'
    assert 'if base and (cur is None or base["d"] > cur["d"]):' in pure, 'a count Massive read later always wins'
    assert 'is_frozen = B.frozen(' in src and 'bool(dry and event.get("as_if_frozen"))' in src, 'only a dry run can pretend Massive has stopped'


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-reference-shelf', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert cfg['timeout'] == 900 and cfg['memory'] == 2048 and len(sch['description']) <= 256
    assert sch['schedule_name'] == 'justhodl-reference-shelf-daily' and sch['cron'] == 'cron(20 4 * * ? *)' and sch['timezone'] == 'UTC'
    src = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'lambda_function.py')
    assert int(re.search(r'^SEC_BUDGET_S = (\d+)', src, re.M).group(1)) < cfg['timeout'] / 2
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == 'justhodl-reference-shelf-daily']
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['state'] == 'ENABLED'
    assert mine[0]['targets'][0]['arn'].endswith(':function:justhodl-reference-shelf') and mine[0]['targets'][0]['input'] == '{}'


if __name__ == '__main__':
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_') and callable(v)]
    for fn in tests:
        fn()
    print('%d tests passed' % len(tests))
