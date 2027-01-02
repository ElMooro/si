"""When PJM answers nothing the last readings stay, but they carry no verdict and add no history point."""
import importlib.util
import io
import json
import os
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def run(prev, points):
    files = {"data/pjm-grid.json": json.dumps(prev).encode(), "data/pjm-grid-history.json": json.dumps({"points": points}).encode()}
    s3 = types.SimpleNamespace(get_object=lambda Bucket, Key: {"Body": io.BytesIO(files[Key])}, put_object=lambda Bucket, Key, Body, **k: files.update({Key: Body}))
    with patch.dict(sys.modules, {"boto3": types.SimpleNamespace(client=lambda *a, **k: s3)}), patch.dict(os.environ, {"PJM_API_KEY": "x"}):
        spec = importlib.util.spec_from_file_location("pjm_test", SRC)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        with patch.object(m, "dm2", return_value=[]), patch.object(m.time, "sleep"):
            m.lambda_handler({}, None)
    return json.loads(files["data/pjm-grid.json"]), json.loads(files["data/pjm-grid-history.json"])["points"]


def packet(days):
    ts = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:00")
    return {"load": {"current_gw": 91.26, "current_ts_ept": ts, "momentum_8d_pct": -2.87}, "forecast": {"peak_gw": 116.93, "current_vs_peak_pct": 78.0},
            "lmp": {"daily_avg": 48.55, "daily_avg_dod_pct": 37.6, "shock_state": "CALM", "latest_ts_ept": ts}}


class T(unittest.TestCase):
    def test_week_old_reading(self):
        same = {"t": "a", "gw": 91.26, "lmp": 48.55, "mom": -2.87}
        doc, points = run(packet(9), [{"t": "0", "gw": 89.5, "lmp": 35.27, "mom": -0.63}, same, dict(same, t="b"), dict(same, t="c")])
        self.assertIn("no reading", doc["ai_demand_read"])
        self.assertEqual({c["state"] for c in doc["canaries"].values()}, {"NO_READING"})
        self.assertIsNone(doc["forecast"]["current_vs_peak_pct"])
        self.assertEqual(doc["load"]["current_gw"], 91.26)
        self.assertEqual([p["t"] for p in points], ["0", "a"])

    def test_two_days_is_the_feeds_usual_delay(self):
        doc, _ = run(packet(2), [])
        self.assertIn("contracting", doc["ai_demand_read"])
        self.assertEqual(doc["canaries"]["lmp_spike"]["state"], "CALM")


if __name__ == "__main__":
    unittest.main()
