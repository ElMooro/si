"""Khalid, Dec 22 2026: "Check my system for bugs and mistakes and stale data and fix them".

A call to lag the market is a short, a call to lead it a long, and NEUTRAL no call. The proven paper book had held 31 names expected
to lag as buys, the live re-grader counted calls to lead as sells, and two more engines read only one of the words."""
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, os.path.join(ROOT, 'aws', 'shared'))
import call_side


def src(engine):
    with open(os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-' + engine, 'source', 'lambda_function.py'), encoding='utf-8') as fh:
        return fh.read()


def test_every_word_of_the_ledger_has_its_side():
    assert [call_side.side(x) for x in ('UP', 'OUTPERFORM', 'DOWN', 'UNDERPERFORM', 'NEUTRAL', 'neutral', None, '')] == [1, 1, -1, -1, 0, 0, 1, 1]
    assert call_side.side(None, missing=0) == 0


def test_engines_that_grade_or_hold_calls_ask_the_same_place():
    for engine in ('engine-leaderboard', 'backtest-harness', 'inverse-harvester'):
        text = src(engine)
        assert '__import__("call_side").side(' in text, engine
        assert '== "UP" else' not in text and '!= "DOWN"' not in text, engine
    assert 'pp_ledger.side(' in src('proven-portfolio') and '!= "DOWN"' not in src('proven-portfolio')


def test_the_paper_books_own_tests_pass():
    run = subprocess.run([sys.executable, os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-proven-portfolio', 'tests', 'run_tests.py')],
                         capture_output=True, text=True, timeout=60)
    assert run.returncode == 0 and '3 tests passed' in run.stdout, run.stdout[-500:] + run.stderr[-500:]
