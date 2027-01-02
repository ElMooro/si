"""An empty family is "no reading", not a count of zero."""
import importlib.util
import io
import json
from pathlib import Path
import sys
import types
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def run(docs):
    puts = {}
    class S3:
        def get_object(self, Bucket, Key):
            if Key not in docs: raise KeyError(Key)
            return {"Body": io.BytesIO(json.dumps(docs[Key]).encode())}
        def put_object(self, Key, Body, **k): puts[Key] = json.loads(Body)
    boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: S3()
    sys.path.insert(0, str(ROOT / "aws/shared"))
    with patch.dict(sys.modules, {"boto3": boto}):
        spec = importlib.util.spec_from_file_location("mc_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        mod.lambda_handler()
    return puts["data/macro-confluence.json"]


def test_two_blind_families_say_so():
    out = run({"data/rotation-dashboard.json": {"avoid": [{"ticker": "XLK"}], "overweight": []}, "data/rebalance-radar.json": {"qtd_proxies": {"SMH": {"qtd_pct": -20}}}})
    tech = next(r for r in out["board"] if r["sector"] == "Technology")
    assert out["families_readable"] == 2
    assert tech["stock_universe_n"] is None and tech["convergence_score"] == 1
    assert tech["families"]["stock_quadrant_cluster"]["evidence"].startswith("no reading")
    assert tech["families"]["sector_posture"]["evidence"].startswith("no reading")
