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

    def test_every_country_by_week(self):
        rows = [dict(row("CPI", "2027-01-04", 1.5, "2.0", None, "BR"), impact="Low"), row("Rate decision", "2027-01-10", 2, 2, 2.25, "EMU"), row("CPI", "2027-01-11", 1, None, None, "US"),
                row("BoE MPC Vote Hike", "2027-01-04", 99, 59, 49, "UK"), {"event": "", "date": "2027-01-04", "country": "US"}, None]
        w = E.world_weeks(rows)
        self.assertEqual(sorted(w), ["2027-01-04", "2027-01-11"])
        self.assertEqual([(r[2], r[3], r[4]) for r in w["2027-01-04"]], [("GB", "BoE MPC Vote Hike", 3), ("BR", "CPI", 1), ("EU", "Rate decision", 3)])
        self.assertEqual(w["2027-01-04"][0][6:9], ["9 of 9", "5 of 9", "4 of 9"])
        self.assertEqual(w["2027-01-04"][1], ["2027-01-04", "12:00", "BR", "CPI", 1, "INFLATION", 1.5, 2.0, None, None])

    def test_days_before_the_window_stay(self):
        put, old = {}, {"rows": [["2027-01-04", "08:00", "US", "Old", 2, "OTHER", 1, None, 2, None], ["2027-01-06", "08:00", "US", "Gone", 2, "OTHER", 1, None, None, None]]}
        s3 = types.SimpleNamespace(put_object=lambda **k: put.update({k["Key"]: json.loads(k["Body"])}), get_object=lambda **k: {"Body": types.SimpleNamespace(read=lambda: json.dumps(old if "weeks/" in k["Key"] else {"weeks": {"2026-12-28": 9}}))})
        with mock.patch.object(E, "s3", s3):
            E.keep_weeks([row("New", "2027-01-06", 1, 2, 3)], "2027-01-05", datetime(2027, 1, 17, tzinfo=timezone.utc))
        self.assertEqual([r[3] for r in put["data/econ-calendar/weeks/2027-01-04.json"]["rows"]], ["Old", "New"])
        self.assertEqual(put["data/econ-calendar/index.json"]["weeks"], {"2026-12-28": 9, "2027-01-04": 2})


if __name__ == "__main__":
    unittest.main()
