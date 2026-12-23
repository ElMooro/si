"""Rate votes keep their split and are not scored; ADP's weekly figure is not held against the monthly forecast."""
import json
import os
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

SRC = Path(__file__).resolve().parents[1] / "source"
sys.path.insert(0, str(SRC))
PUT = {}
fake = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace(put_object=lambda **kw: PUT.update(kw)))
with mock.patch.dict(sys.modules, {"boto3": fake}):
    import importlib.util
    spec = importlib.util.spec_from_file_location("econ_cal_engine", SRC / "lambda_function.py")
    E = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(E)


def run(rows):
    with mock.patch.object(E, "fmp_calendar", return_value=(rows, "ok")):
        E.lambda_handler({}, None)
    return json.loads(PUT["Body"])


def row(event, date, prev, est, act, country="US"):
    return {"event": event, "date": date + " 12:00:00", "country": country, "impact": "High",
            "previous": prev, "estimate": est, "actual": act}


class Calendar(unittest.TestCase):
    def test_votes(self):
        self.assertEqual([E.vote_split(v) for v in (49, 59, 9, 99, 0, 90, 123, None)],
                         [(4, 9), (5, 9), (0, 9), (9, 9), None, None, None, None])
        d = run([row("BoE MPC Vote Hike", "2026-12-17", 99, 59, 49, "UK")])
        r = d["recent"][0]
        self.assertEqual((r["previous"], r["consensus"], r["actual"], r["raw_actual"]), (9, 5, 4, "4 of 9"))
        self.assertIsNone(r["vs_consensus"])
        self.assertEqual(d["recent_surprise_tally"]["total"], 0)

    def test_weekly_adp_has_no_monthly_forecast(self):
        d = run([row("ADP Employment Change (Dec)", "2026-12-22", 2.75, 60, 4.75),
                 row("ADP Employment Change (Dec)", "2027-01-06", 41, 60, 50)])
        by = {r["date"]: r for r in d["recent"]}
        self.assertIsNone(by["2026-12-22"]["surprise"])
        self.assertIsNone(by["2026-12-22"]["raw_estimate"])
        self.assertEqual(by["2027-01-06"]["vs_consensus"], "BELOW")


if __name__ == "__main__":
    unittest.main()
