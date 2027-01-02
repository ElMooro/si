"""A book that never held a hedge has no verdict that "warms up"."""
import importlib.util
import io
import json
from pathlib import Path
import sys
import types
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def run(standing):
    puts = {}
    key = {}
    snaps = {"snapshots": [{"date": "2026-12-%02d" % d, "standing_after_pct": standing} for d in range(1, 6)]}
    class S3:
        def get_object(self, Bucket, Key):
            doc = {"data/tail-hedge.json": {"tail_exposure": {"worst_loss_pct": -5.06}, "hedge_requirement": {"required": False}, "hedge_sleeve": {"payoff_multiple": 6}}}.get(Key)
            if doc is None and "planner" in Key or "history" in Key: doc = snaps
            if doc is None: raise KeyError(Key)
            return {"Body": io.BytesIO(json.dumps(doc).encode())}
        def put_object(self, Key, Body, **k): puts[Key] = json.loads(Body)
    boto = types.ModuleType("boto3"); boto.client = lambda *a, **k: S3()
    sec = types.ModuleType("managed_secret"); sec.managed_secret = lambda *a, **k: "x"
    sys.path.insert(0, str(ROOT / "aws/shared"))
    with patch.dict(sys.modules, {"boto3": boto, "managed_secret": sec}):
        spec = importlib.util.spec_from_file_location("hp_under_test", SRC); mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        mod.fmp_history = lambda s: {}
        mod.lambda_handler({}, None)
    return next(v for k, v in puts.items() if k.endswith("hedge-pnl.json"))


def test_never_held():
    out = run(0)
    assert out["verdict"] == "NO HEDGE HELD" and "none of" not in out["headline"]
    assert "no hedge was held on any of the 5 days" in out["headline"] and "-5.1%" in out["headline"]
    assert "sharpens" not in out["cro_note"]


def test_held_a_few_days_is_still_warming():
    assert run(1.5)["verdict"] == "WARMING"
