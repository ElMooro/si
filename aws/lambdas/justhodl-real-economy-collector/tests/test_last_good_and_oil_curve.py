"""A refused day keeps the last good file; the oil curve comes from our own futures board since EIA ended its prices."""
import ast
import io
import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
KEEP = {"land", "first_and_fourth", "wti_from_board", "leg_wti_term"}
TREE = [n for n in ast.parse(SRC).body if (isinstance(n, ast.FunctionDef) and n.name in KEEP)
        or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "MONTHS")]


class S3:
    def __init__(self, files):
        self.f = {k: json.dumps(v).encode() for k, v in files.items()}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.f[Key])}

    def put_object(self, Bucket, Key, Body, **k):
        self.f[Key] = Body


def space(files, **more):
    env = {"s3": S3(files), "BUCKET": "b", "PREFIX": "w/", "json": json, "datetime": datetime, "timezone": timezone, "EIA_KEY": "k", **more}
    exec(compile(ast.Module(body=TREE, type_ignores=[]), "n", "exec"), env)
    return env


def saved(env, k):
    return json.loads(env["s3"].f[k])


class T(unittest.TestCase):
    def test_refused_day_keeps_last_good(self):
        good = {"leg_id": "x", "status": "OK", "fetched_at": "2026-12-20T00:00:00+00:00", "series": [{"date": "2026-12-19", "value": 5}]}
        env = space({"w/x.json": good})
        self.assertEqual(env["land"]("x", "tier1", "s", "FAILED", detail="busy"), "FAILED")
        got = saved(env, "w/x.json")
        self.assertEqual((got["status"], got["fetched_at"], got["series"]), ("OK", good["fetched_at"], good["series"]))
        self.assertEqual(got["last_failed_try"]["detail"], "busy")

    def test_never_good_says_failed(self):
        env = space({})
        env["land"]("x", "tier1", "s", "FAILED", detail="busy")
        self.assertEqual(saved(env, "w/x.json")["status"], "FAILED")

    def test_oil_curve_from_board(self):
        pts = [["Nov 26", 82.0], ["Dec 26", 81.0], ["Jan 27", 80.5], ["Feb 27", 79.0]]
        board = {"board": [{"root": "CL", "as_of": "2026-12-23", "month_ago_day": "2026-11-23", "month_ago": {"points": pts}, "today": {"points": pts}}]}
        env = space({"data/futures-curves.json": board})
        self.assertEqual(env["leg_wti_term"](), "OK")
        got = saved(env, "w/wti_term.json")
        self.assertEqual(got["metrics"], {"latest_spread": 3.0, "state": "BACKWARDATION", "c1": 82.0})
        self.assertEqual(got["series"][-1]["date"], "2026-12-23")

    def test_gap_in_months_and_ended_source_give_nothing(self):
        env = space({}, eia_seriesid=lambda sid, n: [{"date": "2024-04-05", "value": 86.0}])
        self.assertIsNone(env["first_and_fourth"]([["Jan 27", 1], ["Feb 27", 1], ["Apr 27", 1], ["May 27", 1]]))
        self.assertEqual(env["leg_wti_term"](), "FAILED")


if __name__ == "__main__":
    unittest.main()
