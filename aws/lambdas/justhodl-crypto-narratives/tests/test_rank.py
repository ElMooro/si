"""One tiny coin must not make a falling narrative the leader. No network, no AWS."""
import ast
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
KEEP = {"num", "rank_narratives"}
tree = ast.parse(SRC.read_text(encoding="utf-8"))
ENV = {}
exec(compile(ast.Module(body=[n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name in KEEP)
                              or (isinstance(n, ast.Assign) and n.targets[0].id in ("MIN_MCAP", "MIN_TOKENS"))], type_ignores=[]), "n", "exec"), ENV)


def cat(name, avg, value, mcap=9e8, n=100):
    return {"name": name, "num_tokens": n, "avg_price_change": avg, "market_cap": mcap,
            "market_cap_change": value, "volume_change": 1}


class Rank(unittest.TestCase):
    def test_ranked_by_value_not_by_the_average_coin(self):
        rows = ENV["rank_narratives"]([cat("Gambling", 113.92, -1.02), cat("Sports", -99.94, -2.78),
                                       cat("Portfolio", 14.06, 12.42), cat("Launchpad", -5.15, -5.23)])
        self.assertEqual([r["name"] for r in rows], ["Portfolio", "Gambling", "Sports", "Launchpad"])
        self.assertEqual(rows[1]["avg_price_change_24h"], 113.92)

    def test_missing_value_change_is_left_out_and_never_zero(self):
        rows = ENV["rank_narratives"]([cat("A", 5, None), cat("B", None, 2), cat("tiny", 9, 90, mcap=1e6)])
        self.assertEqual([(r["name"], r["avg_price_change_24h"]) for r in rows], [("B", None)])


if __name__ == "__main__":
    unittest.main()
