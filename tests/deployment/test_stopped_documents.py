"""Khalid, Dec 22 2026: "Check my system for bugs and mistakes and stale data and fix them".

A retired engine's last file keeps its place in the bucket. These tests hold that no pick, size or logged call comes from one:
the asymmetric scorer stopped on Aug 4 2026 and the two front-run readers on Sep 9, and all three were still read as today's."""
import ast
import os
import sys
from datetime import date, datetime, timedelta, timezone

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, os.path.join(ROOT, 'aws', 'shared'))
import current_document
import provider_flow_research


def src(engine):
    with open(os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-' + engine, 'source', 'lambda_function.py'), encoding='utf-8') as fh:
        return fh.read()


def test_a_document_counts_only_while_its_writer_writes():
    today = date(2026, 12, 22)
    get = lambda d: current_document.current('data/x.json', d, today=today)
    assert get({'as_of': '2026-08-04T21:36:17', 'top_setups': [1]}) == {}
    assert get({'generated_at': '2026-12-15T00:00:00Z', 'a': 1})['a'] == 1
    assert get({'a': 1}) == {'a': 1} and get(None) is None and get([1]) == [1]


def test_the_retired_scorer_has_no_vote_in_the_ideas_list_or_the_ranking():
    for key in ('data/asymmetric-scorer.json', 'opportunities/asymmetric-equity.json'):
        assert provider_flow_research.guard(key, {'top_setups': [1]}) == {}
    assert provider_flow_research.guard('data/deep-value.json', {'a': 1}) == {'a': 1}
    assert 'return {}, "stopped, last written ' in src('best-ideas')      # its own list reader, which the shared guard never saw
    assert 'provider_flow_research").guard(key' in src('best-ideas') and 'provider_flow_research").covered(key)' in src('master-ranker')


def test_the_ideas_list_reader_leaves_a_stopped_file_out():
    import io
    import json
    import time
    now = datetime.now(timezone.utc)
    docs = {'data/old.json': {'as_of': (now - timedelta(days=40)).isoformat(), 'top': [{'symbol': 'A', 's': 2}]},
            'data/new.json': {'as_of': now.isoformat(), 'top': [{'symbol': 'A', 's': 2}]}}

    class S3:
        def get_object(self, Bucket, Key):
            return {'Body': io.BytesIO(json.dumps(docs[Key]).encode())}
    keep = [n for n in ast.parse(src('best-ideas')).body if isinstance(n, ast.FunctionDef) and n.name in ('harvest', 'dig', 'num')]
    env = {'s3': S3(), 'S3_BUCKET': 'b', 'json': json, 'time': time, 'datetime': datetime, 'timezone': timezone, 'momentum_guard': lambda k, d: d}
    exec(compile(ast.Module(body=keep, type_ignores=[]), 'ideas', 'exec'), env)
    row = lambda key: env['harvest'](('x', 'X', key, 'top', 'symbol', 's', 'VALUE', '', None))
    assert row('data/old.json')[0] == {} and row('data/old.json')[1].startswith('stopped, last written ')
    assert list(row('data/new.json')[0]) == ['A']


def test_sizes_briefs_and_logged_calls_read_only_current_files():
    for engine in ('risk-sizer', 'position-sizer-v2', 'ai-brief', 'risk-radar'):
        text = src(engine)
        assert text.count('__import__("current_document").current(') == 1, engine
    tree = ast.parse(src('signal-logger'))
    fs3 = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'fs3')
    assert 'current_document' in ast.dump(fs3)


def test_the_harvester_registers_nothing_from_an_old_file():
    tree = ast.parse(src('signal-harvester'))
    keep = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == 'list_outputs')
            or (isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'MAX_SOURCE_DAYS')]
    now = datetime.now(timezone.utc)

    class S3:
        def get_paginator(self, _):
            return self

        def paginate(self, **_):
            return [{'Contents': [{'Key': 'data/old.json', 'LastModified': now - timedelta(days=140)},
                                  {'Key': 'data/new.json', 'LastModified': now - timedelta(days=1)}]}]
    env = {'s3': S3(), 'S3_BUCKET': 'b', 'SKIP_SUBSTR': (), 'datetime': datetime, 'timezone': timezone,
           'public_source_allowed': lambda k: True, 'research_output_source': lambda k: False}
    exec(compile(ast.Module(body=keep, type_ignores=[]), 'harvester', 'exec'), env)
    assert env['list_outputs']() == ['data/new.json']
