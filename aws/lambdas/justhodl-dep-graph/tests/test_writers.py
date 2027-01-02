"""Writers come from the engine manifest too, and one file is one file however a page spells its address."""
import importlib.util
from pathlib import Path
import sys
import types
from unittest.mock import MagicMock, patch

SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def load(docs, saved):
    core = types.ModuleType("jhcore")
    core.s3io = types.SimpleNamespace(get_json=lambda k, default=None: docs.get(k, default), put_json=lambda k, v, **kw: saved.update({k: v}))
    core.notify = types.SimpleNamespace(alert=lambda *a: None)
    boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: MagicMock()
    exc = types.ModuleType("botocore.exceptions"); exc.ClientError = Exception
    with patch.dict(sys.modules, {"jhcore": core, "boto3": boto, "botocore": types.ModuleType("botocore"), "botocore.exceptions": exc}):
        spec = importlib.util.spec_from_file_location("dep_graph_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
    return mod


def run(docs):
    saved = {}
    m = load(docs, saved)
    m.list_justhodl_lambdas = lambda: [{"name": n, "desc": ""} for n in ("justhodl-a", "justhodl-b", "justhodl-c")]
    m.scan_lambda_source_reads = lambda n: {n: {"justhodl-a": {"reads": ["data/a.json"], "writes": []}, "justhodl-b": {"reads": ["data/a.json", "data/gone.json"], "writes": ["data/b.json"]},
                                                 "justhodl-c": {"reads": ["data/c.json"], "writes": []}}[n]}
    m.get_root_html_files = lambda: ["a.html"]
    m.scan_page_reads = lambda p: {p: ["data/a.json"]}
    m.lambda_handler()
    return m, saved["data/dependency-graph.json"]


MANIFEST = {"generated_at": "2026-12-23", "engines": [{"engine": "justhodl-a", "keys": ["data/a.json"]}, {"engine": "justhodl-c", "keys": ["data/c.json"]}]}


def test_a_file_named_in_a_constant_has_a_writer_and_a_reach():
    _, g = run({"data/engine-manifest.json": MANIFEST})
    assert g["feeds_no_writer"] == ["data/gone.json"] and g["stats"]["feeds_no_writer"] == 1
    assert g["blast_radius"]["justhodl-a"] == ["a.html", "justhodl-b"]
    assert g["orphan_lambdas"] == ["justhodl-b"]          # c is known only from the manifest: not called unread
    assert g["orphan_feeds"] == ["data/b.json"]


def test_without_the_manifest_the_scan_stands_alone():
    _, g = run({})
    assert g["feeds_no_writer"] == ["data/a.json", "data/c.json", "data/gone.json"]


def test_one_spelling_per_file():
    m = load({}, {})
    assert {m.clean_key(x) for x in ("ai.json", "data/ai.json", "/ai.json", "/data/ai.json", "data//ai.json")} == {"data/ai.json"}
