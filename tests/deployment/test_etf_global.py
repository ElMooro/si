"""ETF Global's own files from AWS Data Exchange (Khalid subscribed the account on 2026-11-30: "make sure everything is
good on your end").

justhodl-etf-global is the one on this side that may read them. 0.1.0 looks only: it answers {"probe": true}, writes
nothing, has no schedule, starts nothing. A signed address is never returned or logged, and no identifier of a
security leaves the function.
"""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-etf-global')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=180)
    assert run.returncode == 0 and '3 tests passed' in run.stdout, run.stdout[-600:] + run.stderr[-600:]


def test_it_looks_and_writes_nothing_and_starts_nothing():
    src = text('aws', 'lambdas', 'justhodl-etf-global', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-global', 'source', 'eg_read.py')
    assert not re.findall(r'https?://', src)                              # it asks Data Exchange through the SDK, and a file through the address an export job gives
    assert set(re.findall(r'boto3\.client\("([a-z0-9-]+)"', src)) == {'dataexchange'}
    for word in ('put_object', 'delete_object', '.invoke(', 'put_events', 'sqs', 'sns', 'chain_guard', 'create_data_set', 'create_revision', 'IMPORT_'):
        assert word not in src, word
    assert set(re.findall(r'Type="([A-Z_]+)"', src)) == {'EXPORT_ASSET_TO_SIGNED_URL'}
    for word in ('urllib', 'boto3', 'socket', 'os.environ'):
        assert word not in pure, 'the readers are pure: ' + word
    assert 'if not event.get("probe"):' in src and '"writes": "nothing"' in src


def test_a_signed_address_and_an_identifier_never_leave_it():
    src = text('aws', 'lambdas', 'justhodl-etf-global', 'source', 'lambda_function.py')
    pure = text('aws', 'lambdas', 'justhodl-etf-global', 'source', 'eg_read.py')
    assert src.count('print(') == 1 and src.count('.get("SignedUrl")') == 1          # the address is read in one place, inside peek()
    body = src.split('def peek(')[1].split('\ndef ')[0]
    assert 'return resp.read(), None' in body and 'return None, type(exc).__name__' in body and 'str(exc)' not in src      # an error's text can carry the address
    assert not re.search(r'out\[[^\]]*\]\s*=\s*url|"url"|\burl\b[^\n]*print', src)
    assert 'R.safe_row(names, row)' in src and 'if SECRET_COL.search(name) or id_shaped(v):' in pure
    assert chr(64) not in src and chr(64) not in pure


def test_it_runs_under_its_own_sealed_role_and_no_other_engine_does():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-global', 'config.json'))
    assert cfg['role'] == 'arn:aws:iam::857687956942:role/justhodl-etf-global-role' and cfg['update_role'] is True
    op = text('aws', 'ops', 'STAGED', 'ops_7120_data_exchange_read_grant.py')
    for word in ('justhodl-deny-rogue-compute', 'justhodl-deny-fleet-self-modify', '"lambda.amazonaws.com"', 'EXPORT_ASSET_TO_SIGNED_URL', 'data/warm/etf-global/'):
        assert word in op, word
    for word in ('put_user_policy', 'attach_user_policy', 'put_group_policy', 'attach_group_policy', 'create_policy(', '"s3:*"', '"dataexchange:*"'):
        assert word not in op, word                                    # nothing is granted to a user or a group, and nothing wide
    assert '"Sid": "ItsOwnCorner", "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"]' in op     # its own corner, and no delete
    others = []
    base = os.path.join(ROOT, 'aws', 'lambdas')
    for name in os.listdir(base):
        path = os.path.join(base, name, 'config.json')
        if name != 'justhodl-etf-global' and os.path.isfile(path):
            with open(path, encoding='utf-8') as fh:
                if 'justhodl-etf-global-role' in fh.read():
                    others.append(name)
    assert not others, others


def test_it_has_no_schedule_yet():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-etf-global', 'config.json'))
    assert 'eventbridge_scheduler' not in cfg and 'Schedule' not in cfg and len(cfg['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    assert not [x for x in man['schedules'] if 'etf-global' in x['name'] and 'justhodl-etf-global-desk' not in x['name'] and x['targets'][0]['arn'].endswith(':function:justhodl-etf-global')]
