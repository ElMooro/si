"""World money supply: matched by month, never shown as current when a source stopped."""
import importlib.util
import json
import sys
import types
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "shared"))
boto = types.ModuleType("boto3")
boto.client = lambda *a, **k: None
sys.modules.setdefault("boto3", boto)
spec = importlib.util.spec_from_file_location("gap_metrics", Path(__file__).resolve().parents[1] / "source/lambda_function.py")
gm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gm)


def months(y0, y1, last=12):
    return ["%d-%02d" % (y, m) for y in range(y0, y1 + 1) for m in range(1, 13) if y < y1 or m <= last]


def test_growth_is_on_the_same_month_a_year_before():
    ms = months(2020, 2026, 11)
    us = {m: 100.0 + i for i, m in enumerate(ms) if m != "2025-10"}
    r = gm.global_m2_build({"US": us, "EA": {m: 100.0 for m in ms}}, date(2026, 12, 22))
    i = {m: 100.0 + k for k, m in enumerate(ms)}
    assert r["as_of_month"] == "2026-11"
    assert r["yoy_impulse_pct"] == round(100 * ((i["2026-11"] + 100) / (i["2025-11"] + 100) - 1), 2)
    assert "2026-10" not in dict(r["history"]) and r["by_country_yoy_pct"]["EA"] == 0


def test_a_source_that_stopped_is_not_shown_as_today():
    r = gm.global_m2_build({"US": {m: 1.0 for m in months(2015, 2026, 11)}, "JP": {m: 1.0 for m in months(2015, 2023, 11)}}, date(2026, 12, 22))
    assert r["status"] == "DEGRADED" and "yoy_impulse_pct" not in r and "2023-11" in r["note"]


def test_units_and_sources():
    ms = months(2015, 2026, 11)
    docs = {"DEXUSEU": 1.1, "DEXJPUS": 150.0, "DEXCHUS": 7.0, "M2SL": 22000.0}
    gm.fred_series = lambda sid, start: [(m + "-01", docs[sid]) for m in ms]
    gm.ecb_m2 = lambda: {m: 15_000_000.0 for m in ms}
    gm.boj_m2 = lambda t: {m: 12_500_000.0 for m in ms}
    gm.china_m2 = lambda: {m: 350.0 for m in ms}
    r = gm.m_global_m2()
    assert r["by_country_usd_bn"] == {"US": 22000, "EA": 16500, "JP": 8333, "CN": 50000}, r["by_country_usd_bn"]
    assert r["legs"] == ["CN", "EA", "JP", "US"] and len(r["history_without_china"]) > 100


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests: t()
    print("%d tests passed" % len(tests))
