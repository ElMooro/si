"""A search that failed is unknown, never "0 filings": executive moves, restructuring and new registrants. No network, no AWS."""
import importlib.util
import json
import sys
import types
from pathlib import Path
from unittest.mock import patch

LAMBDAS = Path(__file__).resolve().parents[2]
HIT = {"_id": "x:a.htm", "_source": {"adsh": "0-0-1", "items": ["5.02", "2.05"], "file_date": "2026-12-20", "ciks": ["1"], "display_names": ["A CO  (AA) (CIK 0000000001)"]}}


def run(engine, answer):
    fakes = {"boto3": types.ModuleType("boto3"), "managed_secret": types.ModuleType("managed_secret")}
    fakes["boto3"].client = lambda *a, **k: None
    fakes["managed_secret"].managed_secret = lambda *a, **k: ""
    spec = importlib.util.spec_from_file_location("m_" + engine.replace("-", "_"), LAMBDAS / ("justhodl-" + engine) / "source/lambda_function.py")
    m = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, fakes):
        spec.loader.exec_module(m)
    out = {}

    def put(**k):
        if k["Key"] == m.OUT_KEY:
            out.update(json.loads(k["Body"]))

    def missing(**k):
        raise KeyError
    m.s3 = types.SimpleNamespace(put_object=put, get_object=missing)
    m._edgar = answer
    m._fmp = lambda *a, **k: None
    if hasattr(m, "classify"):
        m.classify = lambda r: r.update(classification="departure", roles_mentioned=[]) or r
    m.lambda_handler()
    return out


ok = {"hits": {"total": {"value": 1}, "hits": [HIT]}}


def test_executive_moves():
    bad = run("talent-migration", lambda *a, **k: (None, "HTTPError: HTTP Error 500"))
    assert bad["n_total"] is None and bad["n_departures"] is None and bad["search"]["status"] == "failed" and "500" in bad["search"]["error"]
    good = run("talent-migration", lambda *a, **k: (ok, None))
    assert good["n_total"] == 1 and good["n_departures"] == 1 and good["search"]["status"] == "ok"
    quiet = run("talent-migration", lambda *a, **k: ({"hits": {"total": {"value": 0}, "hits": []}}, None))
    assert quiet["n_total"] == 0 and quiet["search"]["status"] == "ok"


def test_structural_pre_signals():
    bad = run("structural-pre-signals", lambda *a, **k: (None, "u", "HTTP 500"))
    assert bad["restructuring"]["n"] is None and bad["buildout"]["n"] is None and bad["buildout"]["status"] == "search_failed"
    good = run("structural-pre-signals", lambda *a, **k: (ok, "u", None))
    assert good["restructuring"]["n"] == 1 and good["buildout"]["n"] == 1 and good["buildout"]["status"] == "ok"


def test_new_registrants():
    half = run("universe-discovery", lambda q, forms, *a, **k: (None, "HTTP 500") if forms == "10-12G" else (ok, None))["new_registrants"]
    assert half["n"] == 1 and half["status"] == "partial_search_failed" and half["forms_missing"] == ["10-12G"]
    assert run("universe-discovery", lambda *a, **k: (None, "HTTP 500"))["new_registrants"]["n"] is None
