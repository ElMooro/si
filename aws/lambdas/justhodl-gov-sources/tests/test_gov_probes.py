"""The probes read the answer's own dates and ask each agency in its own code."""
import json, os, sys, pathlib
from datetime import datetime, timezone
from unittest.mock import patch
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "source"))
import lambda_function as g


def sdmx(series_dims, series, times, wrap=False):
    d = {"structure": {"dimensions": {"series": series_dims, "observation": [
        {"id": "TIME_PERIOD", "values": [{"id": t} for t in times]}]}}, "dataSets": [{"series": series}]}
    return json.dumps({"data": d} if wrap else d).encode()


def test_ecb_one_request_with_dates_and_tenors():
    doc = sdmx([{"id": "FREQ", "values": [{"id": "B"}]}, {"id": "DATA_TYPE_FM", "values": [{"id": "SR_10Y"}, {"id": "SR_2Y"}]}],
               {"0:0": {"observations": {"0": [3.28]}}, "0:1": {"observations": {"0": [2.1]}}}, ["2026-12-22"])
    with patch.object(g, "_get", return_value=doc) as m:
        r = {x["name"]: x for x in g.p_ecb()}
    assert m.call_count == 1 and "SR_2Y+SR_3Y+SR_5Y+SR_10Y" in m.call_args[0][0]
    assert r["Euro area 10Y AAA yield"]["value"] == 3.28 and r["Euro area 10Y AAA yield"]["asof"] == "2026-12-22"
    assert r["Euro area 2Y AAA yield"]["value"] == 2.1
    assert r["Euro area 3Y AAA yield"]["ok"] is False and r["Euro area 3Y AAA yield"]["value"] is None


def test_ecb_refusal_reads_as_missing():
    with patch.object(g, "_get", side_effect=TimeoutError()):
        assert all(x["ok"] is False and x["value"] is None for x in g.p_ecb())


def test_norway_dates():
    doc = sdmx([{"id": "TENOR", "values": [{"id": "10Y"}]}], {"0": {"observations": {"0": ["4.278"]}}}, ["2026-12-22"], True)
    with patch.object(g, "_get", return_value=doc):
        assert g.p_norges()[0]["asof"] == "2026-12-22"


def test_greece_is_el():
    seen = []
    def get(url, *a, **k):
        seen.append(url)
        return json.dumps({"value": {"0": 145.0}, "dimension": {"time": {"category": {"index": {"2025": 0}}}}}).encode()
    with patch.object(g, "_get", side_effect=get):
        out = g.p_eurostat()
    assert any("geo=EL&" in u for u in seen) and not any("geo=GR&" in u for u in seen)
    assert [x for x in out if x["name"] == "GR gov debt/GDP"][0]["ok"]


def test_tankan_asks_in_quarters():
    seen = []
    def get(url, *a, **k):
        seen.append(url)
        n = 24
        return json.dumps({"RESULTSET": [{"VALUES": {"VALUES": [100 + i for i in range(n)], "SURVEY_DATES": list(range(n))}}]}).encode()
    with patch.object(g, "_get", side_effect=get):
        out = g.p_boj()
    n = datetime.now(timezone.utc)
    assert "&endDate=%d&" % (n.year * 100 + (n.month + 2) // 3) in seen[1]
    assert out[1]["ok"]


def test_imf_list_without_irfcl_is_live():
    body = b'<Structure><Dataflow id="CPI"/>' + b" " * 2000
    with patch.object(g, "_get", return_value=body):
        r = g.p_imf()[0]
    assert r["ok"] is True and "not named" in r["note"]
    with patch.object(g, "_get", return_value=b"<html>" + b" " * 2000):
        assert g.p_imf()[0]["ok"] is False
