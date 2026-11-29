"""The BIS exchange-rate bank (Khalid, 2026-11-29: "Yes" to refreshing the BIS exchange-rate file so the countries with no
quote can be shown monthly): justhodl-bis-xru asks the BIS once a day, keeps the whole monthly file, and the Dollar desk's
engine reads exactly what it writes."""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENGINE = ROOT / 'aws/lambdas/justhodl-bis-xru'
SOURCE = ENGINE / 'source'
DESK = ROOT / 'aws/lambdas/justhodl-dollar-desk/source'


def text(path):
    return (ROOT / path).read_text(encoding='utf-8')


def test_engine_suite_passes_offline():
    run = subprocess.run([sys.executable, str(ENGINE / 'tests/run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0, run.stdout[-3000:] + run.stderr[-2000:]
    assert '5 tests passed' in run.stdout, run.stdout[-400:]


def test_one_request_to_the_bis_and_no_other_door():
    assert sorted(p.name for p in SOURCE.glob('*.py')) == ['lambda_function.py', 'xru_bank.py']
    handler, bank = (SOURCE / 'lambda_function.py').read_text(encoding='utf-8'), (SOURCE / 'xru_bank.py').read_text(encoding='utf-8')
    assert handler.count('urlopen(') == 1 and handler.count('https://') == 1
    assert 'SOURCE = "https://stats.bis.org/api/v1/data/WS_XRU/M.../all?startPeriod=2000-01&format=csv"' in handler and 'AGENT = "JustHodlBot/1.0 justhodl-bis-xru"' in handler
    for word in ('urlopen', 'boto3', 'http'):
        assert word not in bank, 'the parser is pure: ' + word
    for src in (handler, bank):
        for word in ('apikey', 'api_key', 'managed_secret', 'telegram', 'delete_object', '\x40'):
            assert word not in src, word
    # the keys it writes are literal in the handler, the summary last; an answer that is not the whole file replaces nothing
    assert 'RAW_KEY = "data/warm/bis/xru/WS_XRU_M.csv.gz"' in handler and 'BANK_KEY = "data/warm/bis/xru/monthly.json.gz"' in handler and 'SUMMARY_KEY = "data/warm/bis/xru/latest-summary.json"' in handler
    assert handler.count('s3.put_object(') == 3 and handler.index('raise RuntimeError("the BIS\'s answer replaces nothing') < handler.index('s3.put_object(')
    assert handler.index('if event.get("dry_run"):') < handler.index('s3.put_object(') and 'if out["changed"]:' in handler
    assert 'MIN_AREAS = 150' in bank and 'NEWEST_WITHIN = 4' in bank


def test_config_and_schedule_are_declared_once_a_day_before_the_dollar_desk():
    cfg = json.loads(text('aws/lambdas/justhodl-bis-xru/config.json'))
    assert cfg['runtime'] == 'python3.12' and cfg['memory'] == 512 and cfg['timeout'] == 120 and cfg['handler'] == 'lambda_function.lambda_handler'
    assert len(cfg['description']) <= 256 and cfg['env'] == {'S3_BUCKET': 'justhodl-dashboard-live'}
    sched = cfg['eventbridge_scheduler']
    assert sched['schedule_name'] == 'justhodl-bis-xru-daily' and sched['cron'] == 'cron(37 21 * * ? *)' and sched['timezone'] == 'UTC'
    manifest = json.loads(text('config/schedule-manifest.json'))
    mine = [e for sec in ('rules', 'schedules') for e in manifest[sec] if any('function:justhodl-bis-xru' in (t.get('arn') or '') for t in e.get('targets') or [])]
    assert len(mine) == 1, 'one schedule and no other starts this engine: one request to the BIS in 24 hours'
    assert mine[0]['name'] == sched['schedule_name'] and mine[0]['expr'] == sched['cron'] and mine[0]['state'] == 'ENABLED' and mine[0]['kind'] == 'scheduler'
    desk = json.loads(text('aws/lambdas/justhodl-dollar-desk/config.json'))['eventbridge_scheduler']['cron']
    assert desk == 'cron(52 23 * * ? *)', 'the bank is checked at 21:37 UTC so the desk at 23:52 UTC reads the day\'s file'


def test_the_dollar_desk_reads_exactly_what_the_bank_writes():
    monthly, handler, bank = (DESK / 'dw_monthly.py').read_text(encoding='utf-8'), (SOURCE / 'lambda_function.py').read_text(encoding='utf-8'), (SOURCE / 'xru_bank.py').read_text(encoding='utf-8')
    assert 'BANK_KEY = "data/warm/bis/xru/monthly.json.gz"' in monthly and 'BANK_KEY = "data/warm/bis/xru/monthly.json.gz"' in handler
    assert 'BANK_SCHEMA = "bis-xru-monthly.v1"' in monthly and 'SCHEMA = "bis-xru-monthly.v1"' in bank
    assert 'FRESH_MONTHS = 6' in monthly and 'put_object' not in monthly and 'urlopen' not in monthly
    # the desk asks the BIS nothing itself: the bank is its only way to those prints
    desk = (DESK / 'dw_desk.py').read_text(encoding='utf-8')
    assert 'monthly = Y.build(store, now, gold_raw, BANDS, _sig)' in desk and desk.index('monthly = Y.build(') > desk.index('for ccy in sorted(picked):')
