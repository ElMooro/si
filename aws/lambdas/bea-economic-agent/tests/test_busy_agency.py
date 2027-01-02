"""A busy agency is asked again, and a block it does not answer keeps its last reading with the day it was read."""
import importlib.util
import io
import json
import pathlib
import sys
import types
import urllib.error
from datetime import datetime, timezone

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SPEC = importlib.util.spec_from_file_location(
    "bea_busy", pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_bea_agent.py")
B = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(B)
NOW = datetime(2026, 12, 24, 14, 15, tzinfo=timezone.utc)


def answers(monkeypatch, codes):
    asked = []

    def urlopen(req, timeout=0):
        code = codes[len(asked)]
        asked.append(code)
        if code != 200:
            raise urllib.error.HTTPError(req.full_url, code, "x", {}, None)
        return io.BytesIO(json.dumps({"BEAAPI": {"Results": {"Data": [{"a": 1}]}}}).encode())
    monkeypatch.setattr(B.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(B.time, "sleep", lambda s: None)
    return asked


def test_busy_is_asked_again(monkeypatch):
    asked = answers(monkeypatch, [503, 503, 200])
    assert B.bea_table("T10701", "Q") == [{"a": 1}] and len(asked) == 3


def test_a_refusal_is_final(monkeypatch):
    asked = answers(monkeypatch, [403, 200])
    try:
        B.bea_table("T10701", "Q")
    except urllib.error.HTTPError as e:
        assert e.code == 403 and len(asked) == 1
    else:
        raise AssertionError("a refusal passed")


def test_last_reading_stays_with_its_day():
    last = {"generated_at": "2026-12-23T22:36:28+00:00", "gdp": {"real_gdp_qoq_saar_pct": 4.3, "quarter": "2026Q3"},
            "income": {"saving_rate_pct": 4.2}}
    out = B.keep_last({"gdp": {}, "income": {"saving_rate_pct": 4.1}}, last, NOW)
    assert out["gdp"]["quarter"] == "2026Q3" and out["_kept"] == {"gdp": "2026-12-23"}
    assert out["income"] == {"saving_rate_pct": 4.1}
    again = B.keep_last({"gdp": {}}, {**out, "generated_at": "2026-12-24T14:15:00+00:00"}, NOW)
    assert again["_kept"]["gdp"] == "2026-12-23"            # the day it was read, not the day it was copied
    old = B.keep_last({"gdp": {}}, {**last, "generated_at": "2026-10-01T00:00:00+00:00"}, NOW)
    assert old["gdp"] == {} and old["_kept"] == {}
