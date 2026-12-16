"""Builds the page test's documents from the engine's own pure logic on its made-up inputs
(aws/lambdas/justhodl-fred-desk-heat/tests/run_tests.py). Run: python make_fixture.py"""
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "aws", "lambdas", "justhodl-fred-desk-heat", "tests"))
import run_tests as T  # noqa: E402

for name, doc in (("soma", T.SOMA), ("bofa", T.BOFA)):
    with open(os.path.join(HERE, name + ".json.gz"), "wb") as fh:
        fh.write(gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), mtime=0))
print("ok")
