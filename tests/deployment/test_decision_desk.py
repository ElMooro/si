"""One graded final decision per topic (Khalid, 2026-12-21 14:45 UTC: "unifiying different data from different engines and
pages to come with with one unified decision ... Analyze them all , rank them based on their importance and grade them all and
finally come up with one final conclusion").

justhodl-decision-desk reads other engines' documents, two private banks of closes, FRED and the warehouse's high yield spread.
It starts nothing, sends nothing and writes only its own three documents."""
import json
import os
import re
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
ENGINE = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-decision-desk')


def text(*parts):
    with open(os.path.join(ROOT, *parts), encoding='utf-8') as fh:
        return fh.read()


def test_engine_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ENGINE, 'tests', 'run_tests.py')], capture_output=True, text=True, timeout=600)
    assert run.returncode == 0 and '16 tests passed of 16' in run.stdout, run.stdout[-800:] + run.stderr[-800:]


def test_pure_modules_and_known_hosts():
    src = text('aws', 'lambdas', 'justhodl-decision-desk', 'source', 'lambda_function.py')
    hosts = set(re.findall(r'https?://([^/"\'?]+)', src))
    assert hosts <= {'api.stlouisfed.org', 'fred.stlouisfed.org', 'justhodl-data-proxy.raafouis.workers.dev', 'justhodl.ai',
                     'site.financialmodelingprep.com'}, hosts
    for mod in ('dd_build.py', 'dd_math.py', 'dd_assets.py', 'dd_context.py'):
        pure = text('aws', 'lambdas', 'justhodl-decision-desk', 'source', mod)
        for word in ('urllib', 'boto3', 'os.environ', 'requests', 'numpy', 'datetime.now', 'import random'):
            assert word not in pure, (mod, word)
    for word in ('lambda_client', '.invoke(', 'put_events', 'sqs', '.publish(', 'anthropic', 'openai', 'log_signal'):
        assert word not in src.lower(), word
    writes = set(re.findall(r'"(data/decision-desk[^"]*)"', src))
    assert writes == {'data/decision-desk.json', 'data/decision-desk/history.json', 'data/decision-desk/_state.json'}, writes
    assert set(re.findall(r'put_json\(client, (\w+)', src)) == {'key', 'DOC', 'HIST', 'STATE'}


def test_weights_are_set_on_the_training_years_only():
    a = text('aws', 'lambdas', 'justhodl-decision-desk', 'source', 'dd_assets.py')
    assert 'TRAIN, TEST_FROM = ("1996-01", "2010-12"), "2011-01"' in a
    assert 'g["train"] = _stat(g["z"], y, months, train[0], train[1], h)' in a and 'if (t is not None and t >= T_MIN' in a


def test_schedule_matches_the_manifest():
    cfg = json.loads(text('aws', 'lambdas', 'justhodl-decision-desk', 'config.json'))
    sch = cfg['eventbridge_scheduler']
    assert len(cfg['description']) <= 256 and len(sch['description']) <= 256
    man = json.loads(text('config', 'schedule-manifest.json'))
    rows = [x for x in man['schedules'] if x['name'] == sch['schedule_name']]
    assert len(rows) == 1 and rows[0]['expr'] == sch['cron'] and rows[0]['state'] == 'ENABLED'
    assert rows[0]['targets'][0]['arn'].endswith(':function:justhodl-decision-desk')


def test_brain_feeds_only_through_the_brain_checks_derived_fields():
    # his brain notes stay private: the desk reads only data/brain-check.json's by_topic block, never a notes document
    src = open(os.path.join(ENGINE, "source", "dd_context.py"), encoding="utf-8").read()
    assert '"data/brain-check.json"' in src and "by_topic" in src
    keys = re.findall(r'"(data/[^"]+\.json)"', src)
    assert [k for k in keys if "brain" in k] == ["data/brain-check.json"] * len([k for k in keys if "brain" in k])
