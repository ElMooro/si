"""The stock ratios worked out from companies' own SEC filings (Khalid, 2026-12-02: "Yes build the free ratios bank from
SEC filings so FMP's ratios can come off the bill ... for US companies, running beside FMP for a few weeks before
anything is switched").

justhodl-sec-ratios asks the SEC which companies filed, reads their facts, and keeps the ratios under FMP's own field
names in a folder for the engines only.  It lays a share of them beside FMP's every day.  No engine reads it yet.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-sec-ratios')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=240)
    assert run.returncode == 0 and '13 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_asks_the_sec_and_fmp_only_and_no_key_or_client_name_is_printed():
    src = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'sr_build.py')
    assert set(re.findall(r'https://([a-z0-9.\-]+)/', src)) == {'financialmodelingprep.com', 'www.sec.gov', 'data.sec.gov'}
    assert 'managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))' in src and src.count('print(') == 1 and src.count('apikey=%s') == 1
    assert 'headers = {"User-Agent": edgar.USER_AGENT, "Accept-Encoding": "gzip"}' in src and 'print(url' not in src and 'str(exc)' not in src
    assert 'SEC_GAP_S = 0.34' in src and 'INTAKE_THREADS = 3' in src, "three threads, a third of a second after each request: under the SEC's ten a second"
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'delete_object', 'delete_objects'):
        assert word not in src, word
    for word in ('urllib', 'http', 'boto3', 'socket'):
        assert word not in pure, 'the builder is pure: ' + word
    assert '\x40' not in src and '\x40' not in pure


def test_it_reads_what_the_warehouse_keeps_and_keeps_the_copy_as_the_weekly_engine_does():
    src = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'lambda_function.py')
    weekly = text('aws', 'lambdas', 'justhodl-xbrl-fundamentals', 'source', 'lambda_function.py')
    shelf = text('aws', 'lambdas', 'justhodl-reference-shelf', 'source', 'lambda_function.py')
    assert 'RAW_PREFIX = "data/xbrl-raw/"' in src and 'RAW = RAW_PREFIX + "CIK%010d.json"' in src and 'RAW_PREFIX = "data/xbrl-raw/"' in weekly and 'key = RAW_PREFIX + "CIK%s.json" % cik10' in weekly
    assert 'INDEX = "data/xbrl-fundamentals-index.json"' in src and 'INDEX_KEY = "data/xbrl-fundamentals-index.json"' in weekly
    assert 'Metadata={"sec-etag": new} if new else {}' in src and 'sec_etag = (head.get("Metadata") or {}).get("sec-etag")' in weekly, "the copy carries the SEC's ETag as the weekly engine expects"
    assert 'ContentType="application/json", Metadata=' in src and 'cached = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8"))' in weekly, 'the copy is plain JSON, as the weekly engine reads it'
    assert 'SHELF_STATE = "data/warm/massive-standin/_index/reference-state.json.gz"' in src and 'STATE = SHELF + "_index/reference-state.json.gz"' in shelf
    assert '"shares": shares' in shelf and '(shelf.get(spell(t)) or {}).get("w")' in src, "the shelf's weighted share count is the one used"
    assert 'PRICES = "data/warm/polygon-full/grouped/"' in src and 'MASSIVE = "data/warm/polygon-full/grouped/%s/%s.json.gz"' in text('aws', 'lambdas', 'justhodl-us-eod', 'source', 'lambda_function.py')


def test_us_filers_only_and_fmps_own_definitions():
    pure = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'sr_build.py')
    assert 'DOMESTIC = ("10-K", "10-Q", "10-K/A", "10-Q/A", "10-KT", "10-QT")' in pure and pure.count('o.get("form") not in DOMESTIC') == 2
    assert 'EQUITY_QUARTERS = 4' in pure and '"returnOnEquityTTM": _div(income, average_equity(f, EQUITY_QUARTERS) or equity)' in pure
    assert '"quickRatioTTM": _div(s("current_assets") - s("inventory", 0.0), s("current_liabilities"))' in pure and 'debt = total_debt(f, leases=True)' in pure
    assert 'if g("operating_cash_flow") is not None and g("capex") is not None else None' in pure, 'no capital spending tagged: no free cash flow'
    for field in ('priceToEarningsRatioTTM', 'priceToSalesRatioTTM', 'priceToBookRatioTTM', 'returnOnEquityTTM', 'evToEBITDATTM', 'debtToEquityRatioTTM', 'grossProfitMarginTTM',
                  'freeCashFlowYieldTTM', 'currentRatioTTM', 'netProfitMarginTTM', 'operatingProfitMarginTTM', 'dividendYieldTTM', 'netDebtToEBITDATTM', 'marketCap'):
        assert '"%s"' % field in pure, field


def test_the_folder_is_closed_and_nothing_reads_it_yet():
    src = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'lambda_function.py')
    assert 'ROOT = "data/warm/sec-ratios/"' in src
    op = text('aws', 'ops', 'STAGED', 'ops_7167_close_ratios_folder_to_outsiders.py')
    assert 'ADD = ["data/warm/sec-ratios/*"]' in op and 'SID = "JustHodlEnginesOnly20261128"' in op
    readers = []
    for folder in sorted(os.listdir(os.path.join(ROOT, 'aws', 'lambdas'))):
        path = os.path.join(ROOT, 'aws', 'lambdas', folder, 'source', 'lambda_function.py')
        if folder != 'justhodl-sec-ratios' and os.path.exists(path):
            with open(path, encoding='utf-8', errors='replace') as fh:
                if 'warm/sec-ratios/' in fh.read():
                    readers.append(folder)
    assert readers == [], 'nothing is switched: no engine reads the ratios bank yet (%s)' % readers


def test_config_and_schedule_once_a_day():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-sec-ratios', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert cfg['runtime'] == 'python3.12' and cfg['handler'] == 'lambda_function.lambda_handler' and len(cfg['description']) <= 256
    assert cfg['timeout'] == 900 and cfg['memory'] == 3008 and len(sch['description']) <= 256
    assert sch['schedule_name'] == 'justhodl-sec-ratios-daily' and sch['cron'] == 'cron(10 7 * * ? *)' and sch['timezone'] == 'UTC'
    src = text('aws', 'lambdas', 'justhodl-sec-ratios', 'source', 'lambda_function.py')
    intake, raw = (int(re.search(r'^%s = (\d+)' % n, src, re.M).group(1)) for n in ('INTAKE_BUDGET_S', 'RAW_BUDGET_S'))
    assert intake < raw < 840 < cfg['timeout'] and 'if time.time() - started > 840:' in src
    man = json.loads(text('config', 'schedule-manifest.json'))
    mine = [s for s in man['schedules'] if s['name'] == 'justhodl-sec-ratios-daily']
    assert len(mine) == 1 and mine[0]['expr'] == sch['cron'] and mine[0]['state'] == 'ENABLED'
    assert mine[0]['targets'][0]['arn'].endswith(':function:justhodl-sec-ratios') and mine[0]['targets'][0]['input'] == '{}'


if __name__ == '__main__':
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_') and callable(v)]
    for fn in tests:
        fn()
    print('%d tests passed' % len(tests))
