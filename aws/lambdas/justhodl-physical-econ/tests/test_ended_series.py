"""A series that ended years ago is not a live reading just because it was fetched today."""
import ast
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
KEEP = {"clamp", "age_days", "series_last_date_age", "leg_row", "warm_leg"}


class T(unittest.TestCase):
    def test_gate(self):
        now = datetime.now(timezone.utc)
        def leg(day):
            env = {"datetime": datetime, "timezone": timezone, "WARM": "", "s3_json": lambda k: {"status": "OK", "tier": "tier1", "fetched_at": now.isoformat(), "series": [{"date": day, "value": 1}]}}
            exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name in KEEP], type_ignores=[]), "n", "exec"), env)
            return env["warm_leg"]("x", "energy", "X", lambda e: (60, "ok"), 6)
        self.assertEqual(leg("2024-04-05")["status"], "STALE")
        self.assertIsNone(leg("2024-04-05")["expansion_0_100"])
        self.assertEqual(leg((now - timedelta(days=52)).date().isoformat())["status"], "OK")

    def test_old_power_reading_has_no_vote(self):
        def legs(days):
            day = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT23:00")
            docs = {"data/pjm-grid.json": {"load": {"momentum_8d_pct": -2.8, "current_ts_ept": day}, "lmp": {"shock_state": "CALM", "latest_ts_ept": day}}}
            env = {"datetime": datetime, "timezone": timezone, "s3_json": docs.get}
            exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name in KEEP | {"fleet_legs"}], type_ignores=[]), "n", "exec"), env)
            return [x["leg_id"] for x in env["fleet_legs"]()]
        self.assertEqual(legs(2), ["pjm_momentum", "pjm_lmp_shock"])
        self.assertEqual(legs(9), [])


if __name__ == "__main__":
    unittest.main()
