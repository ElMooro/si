"""Builds tests/fixtures/sector-exposure/doc.json.gz from the engine's pure module on seeded made-up walks (shape only,
not market data). Run: python3 tests/fixtures/sector-exposure/make_fixture.py"""
import importlib.util
import gzip
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, '..', '..', '..'))
ENG = os.path.join(ROOT, 'aws', 'lambdas', 'justhodl-sector-exposure')


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


B = load('sx_build_fixture', os.path.join(ENG, 'source', 'sx_build.py'))
T = load('sx_tests_fixture', os.path.join(ENG, 'tests', 'run_tests.py'))
s, idx, mm = T.market()
body = B.build(s, idx, mm, '2026-12-16')
doc = {'engine': 'justhodl-sector-exposure', 'version': 'fixture', 'generated_at': '2026-12-16T23:06:00+00:00',
       'as_of': body['as_of'], 'windows': [{'k': k, 'label': v} for k, v in B.WIN], 'read': B.read(body),
       'rows': body['rows'], 'months': body['months'], 'mrows': body['mrows'], 'corr': body['corr'],
       'rotation': body['rotation'], 'daily': body['daily'], 'weights_history': [],
       'method': ['made-up walks'], 'source': [{'name': 'fixture', 'note': 'made-up walks'}]}
out = os.path.join(HERE, 'doc.json.gz')
with open(out, 'wb') as fh:
    fh.write(gzip.compress(json.dumps(doc, separators=(',', ':')).encode(), 9, mtime=0))
print('wrote', os.path.getsize(out), 'bytes')
