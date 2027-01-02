import importlib.util, os, sys, types
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def load():
    import boto3
    with mock.patch.object(boto3, "client", lambda *a, **k: None):
        spec = importlib.util.spec_from_file_location("machine", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


def doc(rv=25.71, strength=95, as_of="2026-12-23T13:25:35.017157Z"):
    return {"as_of": as_of, "signal_strength": strength, "current_readings": {"spy_realized_vol_21d_pct": rv}, "thresholds": {"normal_hi_pct": 18.0}}


def vol(m, d):
    m.s3_json = lambda k: None
    m.s3_json_multi = lambda ks: (d, ks[0]) if "vol-target" in ks[0] else (None, None)
    m.fred_series = lambda *a: []
    c = m.pillar_forced()
    return (c[0]["support_0_100"], c[0]["detail"]) if c else None


def test_vol_target_pressure():
    m, now = load(), datetime.now(timezone.utc).isoformat()
    support, words = vol(m, doc(as_of=now))
    assert support == 5 and "25.7%" in words and "past the 18%" in words
    assert vol(m, doc(12, 35, now))[0] == 85              # buying back is not selling pressure
    assert vol(m, doc(as_of="2026-01-01T00:00:00Z")) is None and vol(m, doc(rv=None, as_of=now)) is None and vol(m, None) is None
    assert vol(m, {"unwind_score": 30})[0] == 70          # the older document still reads


def test_forced_pillar_reads_todays_field_names():
    m = load()
    docs = {"data/vol-target-unwind.json": doc(as_of=datetime.now(timezone.utc).isoformat()), "data/spx-ma.json": {"breadth": {"above200_pct": 51.7, "above50_pct": 39.4}}}
    m.s3_json = lambda k: docs.get(k)
    m.s3_json_multi = lambda ks: next(((docs[k], k) for k in ks if k in docs), (None, None))
    m.fred_series = lambda *a: []
    got = {c["source"]: c["support_0_100"] for c in m.pillar_forced()}
    assert got == {"vol-target-unwind.json": 5.0, "spx-ma.json": 51.7}


def test_physical_economy_counts_its_readings():
    m = load()
    m.s3_json = lambda k: {"composite_score": 53.9, "composite_label": "NEUTRAL", "trade_signal": {"confidence": "HIGH"}, "n_live_legs": 33} if "physical" in k else None
    assert m.pillar_profits()[0]["detail"] == "NEUTRAL \u00b7 HIGH confidence \u00b7 33 readings"


def test_flow_reads_the_sp500_footprint():
    m, now = load(), datetime.now(timezone.utc).isoformat()
    d = {"generated_at": now, "markets": [{"id": "gold", "score": 90}, {"id": "sp500", "score": 25.0, "verdict": "BUYING", "n_legs": 4}]}
    m.s3_json = lambda k: d if k == "data/smart-money-footprints/assets.json" else None
    c = m.pillar_flow()
    assert [(x["support_0_100"], x["source"]) for x in c] == [(62.5, "smart-money-footprints/assets.json")]
    assert "+25 of 100, buying, from 4 readings" in c[0]["detail"]
    for bad in (None, {}, dict(d, generated_at="2026-01-01T00:00:00Z"), dict(d, markets=[{"id": "sp500", "score": None}])):
        assert m.sp500_footprint(bad) is None
