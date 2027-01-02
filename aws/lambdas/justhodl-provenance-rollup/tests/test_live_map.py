"""The mix is built on the daily dependency map; the map of August is only a fallback."""
import importlib.util
import io
import json
from pathlib import Path
import sys
import types
from unittest.mock import patch
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


class S3:
    def __init__(self, docs): self.docs, self.puts = docs, {}
    def get_object(self, Bucket, Key):
        if Key not in self.docs: raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}
    def put_object(self, Key, Body, **k): self.puts[Key] = json.loads(Body)


OLD = {"data/audit/lambda-graph.json": {"generated_at": "2026-08-05", "engines": {"old": {}}, "feeds": {"data/o.json": {"producers": ["old"]}}, "pages": {}},
       "data/audit/engine-provider-map.json": {"map": {"old": ["polygon"], "e1": ["polygon"]}}}
LIVE = {"generated_at": "2026-12-23", "lambda_io": {"e%d" % i: {"reads": [], "writes": ["data/f%d.json" % i]} for i in range(320)},
        "page_reads": {"p%d.html" % i: ["data/f%d.json" % i] for i in range(120)}, "engine_providers": {"e1": ["sec"], "e2": []}}


def run(docs):
    s3 = S3(docs); boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: s3
    with patch.dict(sys.modules, {"boto3": boto}):
        spec = importlib.util.spec_from_file_location("rollup_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        mod.lambda_handler({}, None)
    return s3.puts["data/audit/data-source-rollup.json"]


def test_live_map_leads_and_unknown_engines_stay_unmapped():
    out = run({**OLD, "data/dependency-graph.json": LIVE})
    assert (out["n_feeds"], out["n_pages"], out["map_generated_at"]) == (320, 120, "2026-12-23")
    assert out["by_page"]["p1.html"] == {"sec": 1.0} and out["by_page"]["p2.html"] == {"computed/internal": 1.0}
    assert out["by_page"]["p3.html"] == {"unmapped": 1.0}


def test_a_missing_or_broken_map_falls_back_and_says_its_date():
    for docs in (OLD, {**OLD, "data/dependency-graph.json": {"lambda_io": {"e1": {}}}}):
        out = run(docs)
        assert out["map_generated_at"] == "2026-08-05" and out["global_feed_counts"] == {"polygon": 1}
