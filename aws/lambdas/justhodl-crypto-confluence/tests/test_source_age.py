"""A source several days old is named but not counted. Offline."""
import ast
import json
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
KEEP = {"_clamp", "norm", "_idof", "_stamp", "_too_old", "collect"}


class Age(unittest.TestCase):
    def test_old_reading_is_not_a_signal(self):
        env = {"json": json, "datetime": datetime, "timezone": timezone}
        body = [n for n in ast.parse(SRC.read_text(encoding="utf-8")).body
                if (isinstance(n, ast.FunctionDef) and n.name in KEEP)
                or (isinstance(n, ast.Assign) and n.targets[0].id == "MAX_AGE_DAYS")]
        exec(compile(ast.Module(body=body, type_ignores=[]), "c", "exec"), env)
        ago = lambda d: (datetime.now(timezone.utc) - timedelta(days=d)).isoformat()
        docs = {"data/a.json": {"generated_at": ago(5), "coins": [{"ticker": "SOL", "s": 80}]},
                "data/b.json": {"as_of": ago(0.2).replace("+00:00", "Z"), "coins": [{"ticker": "ETHUSD", "s": 60}]},
                "data/c.json": {"coins": [{"ticker": "ADA", "s": 50}]}}
        env["_read"] = docs.get
        hits, seen = env["collect"]([(k, k[0], ["coins"], "s", 100, None, .5) for k in ("a.json", "b.json", "c.json")])
        self.assertEqual(sorted(hits), ["ADA", "ETH"])
        self.assertEqual([s["ok"] for s in seen], [False, True, True])
        self.assertIn("older", seen[0]["reason"])


if __name__ == "__main__":
    unittest.main()
