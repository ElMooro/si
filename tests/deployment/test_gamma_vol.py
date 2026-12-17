"""Dealer gamma and volatility desk (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them", on a list that
included dealer gamma, vanna and charm with the zero-gamma flip and call and put walls for SPX/SPY, QQQ and big stocks,
and a volatility surface with skew, term structure, implied vs realised vol, the variance risk premium and the VIX
term structure).

justhodl-gamma-vol reads free option chains (Yahoo, Deribit) and Cboe's index files. It starts nothing and asks no paid
provider and no AI."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-gamma-vol')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, 'aws', 'shared'))
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True,
                         timeout=600, env=env)
    assert run.returncode == 0 and ' tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_free_sources_only_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-gamma-vol', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-gamma-vol', 'source', 'gv_build.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'fc.yahoo.com', 'finance.yahoo.com', '%s.finance.yahoo.com', 'cdn.cboe.com', 'www.cboe.com',
                     'www.deribit.com', 'fred.stlouisfed.org'}, hosts
    for word in ('urllib', 'boto3', 'os.environ', 'requests', 'time.time', 'datetime.now'):
        assert word not in pure, word
    for word in ('anthropic', 'openai', 'lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'wsts', 'apikey', 'api_key'):
        assert word not in src.lower(), word


def test_names_itself_honestly():
    src = text('aws', 'lambdas', 'justhodl-gamma-vol', 'source', 'lambda_function.py')
    assert 'UA = "Mozilla/5.0 (compatible; JustHodl.ai research)"' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-gamma-vol', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-gamma-vol')


def test_sp500_first_and_estimates_labelled():
    src = text('aws', 'lambdas', 'justhodl-gamma-vol', 'source', 'lambda_function.py')
    assert src.index('("SPX", "S&P 500 index"') < src.index('("QQQ"')
    assert 'order = (["SP500"] if sp else [])' in src
    assert '"method": ("Estimates.' in src
    assert src.index('("VIX", "S&P 500 (VIX, 30 days)")') < src.index('("VXN"')


def test_writes_no_other_engines_documents():
    src = text('aws', 'lambdas', 'justhodl-gamma-vol', 'source', 'lambda_function.py')
    for other in ('data/vol-surface.json', 'data/dealer-gex.json', 'data/crypto-gex.json', 'data/vix-curve.json', 'data/gex.json'):
        assert other not in src, other


def test_yahoo_session_builds():
    # 1.0.0 imported http.cookiejar and then defined a helper named http(), so Yahoo() raised on every run
    import importlib.util
    import sys as _sys
    src = __import__('pathlib').Path(__file__).resolve().parents[2] / 'aws' / 'lambdas' / 'justhodl-gamma-vol' / 'source'
    _sys.path.insert(0, str(src))
    try:
        spec = importlib.util.spec_from_file_location('gamma_vol_lambda_function', src / 'lambda_function.py')
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        y = mod.Yahoo(lambda m: None)
        assert y.jar is not None and y.crumb is None
    finally:
        _sys.path.remove(str(src))
