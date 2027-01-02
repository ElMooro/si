"""Two scores are read where their files keep them, and SPY closes come from the site's own bank."""
import importlib.util
import io
import json
from datetime import date, timedelta
from pathlib import Path
import sys
import types
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def run(docs, bank):
    puts = {}
    class Client:
        def get_object(self, Bucket, Key):
            if Key not in docs: raise KeyError(Key)
            return {"Body": io.BytesIO(json.dumps(docs[Key]).encode())}
        def put_object(self, Key, Body, **k): puts[Key] = json.loads(Body)
        def put_parameter(self, **k): puts["ssm"] = json.loads(k["Value"])
        def query(self, **k): return {"Items": []}
    boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: Client()
    shim = types.ModuleType("polygon_bankfirst"); shim.bars = lambda t, complete_only=True, **k: bank
    sys.path.insert(0, str(ROOT / "aws/shared"))
    with patch.dict(sys.modules, {"boto3": boto, "polygon_bankfirst": shim}):
        spec = importlib.util.spec_from_file_location("fleet_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        mod.lambda_handler({}, None)
    return puts


def test_scores_closes_and_grading():
    days = [date.today() - timedelta(days=i) for i in range(90, 0, -1)]
    bank = [{"date": d.isoformat(), "c": 700 - (i % 7)} for i, d in enumerate(days)]
    hist = {"snapshots": [{"date": d.isoformat(), "spy_close": None, "scores": {"vol_radar": float(i % 7)}} for i, d in enumerate(days)]}
    puts = run({"data/vol-radar.json": {"scores": {"spike_risk": 38}}, "data/systemic-stress.json": {"composite": {"score_0_100": 67.4}},
                "data/calibration-fleet-history.json": hist}, bank)
    snaps = puts["data/calibration-fleet-history.json"]["snapshots"]
    assert snaps[-1]["scores"] == {"vol_radar": 38.0, "systemic_stress": 67.4}
    assert snaps[0]["spy_close"] == 700
    rows = {e["name"]: e for e in puts["data/calibration-fleet.json"]["engines"]}
    assert rows["vol_radar"]["n_paired"] >= 60 and rows["vol_radar"]["ic_spearman"] is not None
    assert rows["credit_stress"]["note"].startswith("the source file publishes no such score")
    assert rows["systemic_stress"]["note"].startswith("accumulating")


def test_no_bank_keeps_the_old_closes():
    puts = run({"data/gsi-dim-history.json": {"snapshots": [{"date": "2026-04-20", "spy_close": 708.72}]}}, [])
    assert puts["data/calibration-fleet.json"]["spy_dates_available"] == 1
