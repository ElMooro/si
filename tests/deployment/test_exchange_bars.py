"""The coins and currency crosses Massive is asked for, kept once a day (Khalid, 2026-12-01: "Crypto and currencies").

The FMP price bank keeps most pairs and every index but not nine coins and three crosses.  justhodl-exchange-bars asks
FMP for the ones it lacks and keeps their finished days in the price bank's own shape under data/warm/exchange-bars/,
which the stand-in for Massive (aws/shared/massive_standin.py) reads when the price bank has no file.

1.1.0 (Khalid, 2026-12-02: "the daily coin file ... Building their refreshers is next"): every coin of Massive's own
day files is kept too, and the whole-market coin file of a day is built from them - beside Massive's own while Massive
files it, in its place once Massive has missed two days running.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-exchange-bars')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '18 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_fmp_only_and_the_key_is_never_printed():
    src = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'xb_build.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)/', src)) == {'financialmodelingprep.com'}
    assert 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src and src.count('print(') == 1
    assert 'print(url' not in src and 'str(exc)' not in src
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns'):
        assert word not in src, word


def test_it_keeps_what_the_stand_in_reads_and_leaves_the_price_banks_own_symbols_to_it():
    src = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'xb_build.py')
    stand_in = text('aws', 'shared', 'massive_standin.py')
    assert 'ROOT = "data/warm/exchange-bars/"' in src and 'EXCHANGE_ROOT = "data/warm/exchange-bars/"' in stand_in
    assert 'PRICE_BANK = "data/warm/fmp/historical-price-eod-full/"' in src and 'FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"' in stand_in
    assert 'rec["left_to_the_price_bank"] = newest_theirs' in src
    for sym in ('BTCUSD', 'ETHUSD', 'SOLUSD', 'XRPUSD', 'DOGEUSD', 'LINKUSD', 'PEPEUSD', 'AUDJPY', 'EURJPY', 'NZDJPY'):
        assert '"%s"' % sym in pure, sym
    assert 'if d >= today:' in pure, 'the day still running is never kept'


def test_config_and_schedule_once_a_day_after_the_utc_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-exchange-bars', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert cfg['timeout'] == 600 and cfg['memory'] == 512
    assert sch['schedule_name'] == 'justhodl-exchange-bars-daily' and sch['cron'] == 'cron(20 0 * * ? *)' and sch['timezone'] == 'UTC'
    src = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'lambda_function.py')
    assert int(re.search(r'^BUDGET_S = (\d+)', src, re.M).group(1)) < cfg['timeout']
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == 'justhodl-exchange-bars-daily']
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['state'] == 'ENABLED'
    assert mine[0]['targets'][0]['arn'].endswith(':function:justhodl-exchange-bars') and mine[0]['targets'][0]['input'] == '{}'


def test_the_coin_market_is_massives_own_and_the_built_day_file_never_shadows_massives():
    src = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-exchange-bars', 'source', 'xb_build.py')
    stand_in = text('aws', 'shared', 'massive_standin.py')
    assert 'MASSIVE_DAYS = "data/warm/polygon-bank/grouped-crypto/"' in src and 'BANK_ROOT = "data/warm/polygon-bank/"' in stand_in
    assert 'SHELF = "data/warm/massive-standin/"' in src and 'SHELF_ROOT = "data/warm/massive-standin/"' in stand_in
    assert 'DAY = SHELF + "grouped-crypto/%s/%s.json.gz"' in src and 'BUILT = SHELF + "_built/grouped-crypto/%s/%s.json.gz"' in src
    assert 'for root, label in ((SHELF_ROOT, "shelf"), (BANK_ROOT, "polygon-bank")):\n        got, at = _object("%sgrouped-%s/%s/%s.json.gz" % (root, market, day[:4], day))' in stand_in, 'the stand-in reads the day file the engine writes'
    assert 'label == "shelf" and market == "crypto" and not _finished_by(day, at, _coin_settle_hours())' in stand_in and 'COIN_SETTLE_HOURS = 20.0' in stand_in, \
        'a coin day the engine built before the day was finished at FMP is not an answer (ops 7270, 7271)'
    assert src.count('_put(DAY %') == 1 and 'if run >= B.FROZEN_AFTER:\n            if not dry:\n                _put(DAY % (d[:4], d), doc)' in src
    assert 'FROZEN_AFTER = 2' in pure and 'out["v"] = round(dollars / c * (k if k else 1.0), 6)' in pure, "FMP's volume of a coin is dollars traded; Massive's v is coins (times the coin's factor when one is kept)"
    # 1.2.0: the coin's volume factor - Massive's venues over the worldwide figure - is measured here and read by the stand-in from one object
    assert 'SCALE = SHELF + "_index/coin-volume-scale.json.gz"' in src and 'SCALE_MAX = 5.0' in pure
    assert src.count('_put(SCALE,') == 1 and 'B.SCALE_FRESH_DAYS' in src, "written in one place, and only while Massive's own files are fresh"
    assert 'COIN_RE = re.compile(r"[A-Z0-9]{1,12}USD")' in pure and 'UNIVERSE_DAYS = 1800' in pure
    assert 'delete_object' not in src


if __name__ == '__main__':
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_') and callable(v)]
    for fn in tests:
        fn()
    print('%d tests passed' % len(tests))
