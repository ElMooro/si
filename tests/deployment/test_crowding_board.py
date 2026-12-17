"""Hedge fund crowding board (Khalid, 2026-12-17 05:06 UTC, "I like these build all of them", item 6: stocks most
owned by hedge funds at once from 13F overlap, plus short interest and borrow cost, ranked by forced-exit risk).

justhodl-crowding-board reads the SEC's own 13F data sets (bank copies and sec.gov), the factor book, the borrow bank
and FMP month-end prices. It starts nothing, logs no signal and asks no AI. Its private bank keeps CUSIPs; no public
document may carry one, and borrow readings are published only for rows on its own boards."""
import importlib.util
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-crowding-board')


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


def test_it_starts_nothing_and_asks_only_sec_and_fmp():
    src = text('aws', 'lambdas', 'justhodl-crowding-board', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'%]+)', src))
    assert hosts <= {'www.sec.gov', 'financialmodelingprep.com'}, hosts
    for f in ('cb_build.py', 'cb_funds.py', 'cb_sec.py'):
        pure = text('aws', 'lambdas', 'justhodl-crowding-board', 'source', f)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'datetime.now', 'time.time'):
            assert word not in pure, (f, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', 'sns', 'anthropic', 'openai', 'log_signal', 'numpy'):
        assert word not in src.lower(), word


def test_private_bank_and_public_paths():
    src = text('aws', 'lambdas', 'justhodl-crowding-board', 'source', 'lambda_function.py')
    for doc in ('data/crowding-board.json', 'data/crowding-board/history.json', 'data/crowding-board/funds.json', 'data/crowding-board/hf-book.json'):
        assert '"%s"' % doc in src, doc
    bank = re.search(r'BANK = "([^"]+)"', src).group(1)
    assert not bank.startswith('data/') and bank.endswith('/')
    assert 'borrow_read.excerpt(' in src


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-crowding-board', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    assert cfg.get('ephemeral_storage', 512) >= 4096
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-crowding-board')


def test_market_makers_left_out_and_styles():
    F = load('cb_funds')
    pats = ' '.join(p for p, _, _ in F.FUNDS).lower()
    assert 'jane street' not in pats and 'susquehanna' not in pats
    assert set(s for _, s, _ in F.FUNDS) <= {'fundamental', 'activist', 'multi', 'quant', 'macro'}
    assert len(F.FUNDS) >= 60 and F.TOP10_STYLES == ('fundamental', 'activist')
    B = load('cb_build')
    assert abs(sum(B.LONG_PARTS.values()) - 1) < 1e-9 and abs(sum(B.SHORT_PARTS.values()) - 1) < 1e-9
