"""A long is shares held: call options are listed apart, and one fund's many lines count once. No network, no AWS."""
import importlib.util
import json
import sys
import types
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
XML = "<informationTable>" + "".join(
    "<infoTable><nameOfIssuer>%s</nameOfIssuer><cusip>%s</cusip><value>%d</value><sshPrnamt>%d</sshPrnamt>%s</infoTable>" % (
        n, c, v, q, "<putCall>%s</putCall>" % pc if pc else "")
    for n, c, v, q, pc in (("SHARONAI HOLDINGS INC", "778920306", 440, 80, None), ("NEBIUS GROUP N.V.", "N97284108", 70, 3, "Call"),
                           ("NEBIUS GROUP N.V.", "N97284108", 66, 2, "Call"), ("CLEANSPARK INC", "18452B209", 38, 30, None),
                           ("CLEANSPARK INC", "18452B209", 8, 6, None), ("NVIDIA CORP", "67066G104", 5, 1, "Put"))) + "</informationTable>"


def run():
    fake = types.ModuleType("boto3")
    fake.client = lambda *a, **k: None
    spec = importlib.util.spec_from_file_location("sm13f", SRC)
    m = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"boto3": fake}):
        spec.loader.exec_module(m)
    out = {}
    m.s3 = types.SimpleNamespace(put_object=lambda **k: out.update(json.loads(k["Body"])))

    def get(url, raw=False):
        if "submissions" in url:
            return {"filings": {"recent": {"form": ["13F-HR"], "accessionNumber": ["0-0-0"], "reportDate": ["2026-09-30"], "filingDate": ["2026-11-16"]}}}
        if url.endswith("index.json"):
            return {"directory": {"item": [{"name": "table.xml"}]}}
        return XML.encode() if raw else None
    m._get = get
    m._read_s3 = lambda k: {"778920306": {"ticker": "SHAZ"}, "18452B209": {"ticker": None}} if "cusip" in k else {
        "summary": {"top_setups": [{"symbol": "NBIS", "discount_to_implied_pct": 40}, {"symbol": "CLSK", "discount_to_implied_pct": 20}]}}
    m.lambda_handler({}, None)
    return out


def test_calls_are_not_longs_and_lines_are_not_funds():
    out = run()
    f = out["funds"][0]
    assert (f["n_longs"], f["n_calls"], f["n_puts"]) == (3, 2, 1)
    assert [r["ticker"] for r in f["top_longs"]] == ["SHAZ", "CLSK", "CLSK"] and all(r["put_call"] is None for r in f["top_longs"])
    assert [(r["ticker"], r["n_funds_long"]) for r in out["confluence_cheap_and_backed"]] == [("CLSK", 1)]  # NBIS is held by calls only
    assert out["call_options_on"] == ["NBIS"] and out["shorting_signal"] == ["NVDA"]
    assert (f["value_shares"], f["value_calls"], f["value_puts"]) == (486, 136, 5)
