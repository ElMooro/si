"""Factor risk model (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them", item 1: a Barra-style factor
risk model splitting every stock's moves into value, momentum, size, quality, low volatility and sector, with daily
factor returns, exposures per stock and factor crowding).

justhodl-factor-model reads only documents already in the bucket plus Kenneth French's free data library, starts
nothing, logs no signal and asks no AI. Its exposures file is the reusable one other engines read."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-factor-model')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def load(name):
    src = os.path.join(ENGINE, 'source')
    spec = importlib.util.spec_from_file_location(name, os.path.join(src, name + '.py'))
    mod = importlib.util.module_from_spec(spec)
    saved = dict(sys.modules)
    sys.path.insert(0, src)
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(src)
        for k in list(sys.modules):
            if k not in saved:
                del sys.modules[k]
    return mod


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=300)
    assert run.returncode == 0 and '0 failed' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_it_starts_nothing_and_asks_only_french():
    src = text('aws', 'lambdas', 'justhodl-factor-model', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\']+)', src))
    assert hosts == {'mba.tuck.dartmouth.edu'}, hosts
    for f in ('fm_build.py', 'fm_math.py'):
        pure = text('aws', 'lambdas', 'justhodl-factor-model', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'datetime.now', 'time.time'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'numpy'):
        assert word not in src.lower(), word


def test_outputs_and_private_bank():
    src = text('aws', 'lambdas', 'justhodl-factor-model', 'source', 'lambda_function.py')
    assert 'EXPOSURES = "data/factor-model/exposures.json"' in src and 'DOCUMENT = "data/factor-model.json"' in src
    bank = re.search(r'BANK = "([^"]+)"', src).group(1)
    assert not bank.startswith('data/') and bank.endswith('/')


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-factor-model', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-factor-model')


def test_the_asked_styles_and_sp500_first():
    B = load('fm_build')
    names = [n for _, n in B.STYLES]
    assert names[:5] == ['Value', 'Momentum', 'Size', 'Quality', 'Low volatility']
    assert len(B.SECTORS) == 11 and B.FACTORS[0] == 'market'
    src = text('aws', 'lambdas', 'justhodl-factor-model', 'source', 'lambda_function.py')
    assert 'stocks.sort(key=lambda r: (-r["sp"], -r["ld"]' in src
    assert B.long_record([('1990-01', 0.01)] * 1 + [('%d-%02d' % (y, m), 0.0) for y in range(1991, 2000) for m in range(1, 13)], '1996-01')['from'] == '1996-01'
