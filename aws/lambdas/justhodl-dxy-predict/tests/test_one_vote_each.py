"""Pegged currencies never raise an alarm or vote, and one gauge under two names counts once.
The same helpers live in justhodl-blackswan-watch, so both files are checked. No network."""
import ast
import math
import sys
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

LAMBDAS = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True


def load(name):
    """The scoring functions of one engine without its imports, stores or clients."""
    text = (LAMBDAS / name / "source/lambda_function.py").read_text(encoding="utf-8")
    want = {"fx_pair", "is_pegged", "quiet_peg", "one_vote_each", "analyze", "score_row", "ols_slope",
            "trend_block", "dxy_polarity"}
    keep = {"USD_PEGGED", "PEG_BREAK_PCT", "POLARITY", "TREND_WIN", "SRC_OF"}
    body = [n for n in ast.parse(text).body
            if (isinstance(n, ast.FunctionDef) and n.name in want)
            or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", None) in keep)]
    sys.modules["blackswan_resolver"] = types.SimpleNamespace(paid_out=lambda _s, se: se)
    env = {"math": math, "datetime": datetime, "timezone": timezone,
           "extract_series": lambda n: (n or {}).get("series"),
           "extract_latest": lambda n: (None, None), "cadence_label": lambda _s: "DoD"}
    exec(compile(ast.Module(body=body, type_ignores=[]), name, "exec"), env)
    return env


def series(level, moves):
    d, v, out = datetime.now(timezone.utc) - timedelta(days=len(moves)), level, []
    for i, m in enumerate(moves):
        v *= 1 + m / 100
        out.append({"date": (d + timedelta(days=i)).date().isoformat(), "value": v})
    return {"series": out}


QUIET = [0.05 if i % 2 else -0.05 for i in range(120)]


class OneVoteEach(unittest.TestCase):
    def setUp(self):
        self.engines = [load("justhodl-dxy-predict"), load("justhodl-blackswan-watch")]

    def test_pegged_currency_is_shown_but_never_scored(self):
        for e in self.engines:
            r = e["analyze"]("FX_IDC:KYDUSD", series(1.2, QUIET + [-0.65]), "Cayman dollar")
            self.assertEqual((r["move_z"], r["move_state"], r["range_pos_pct"], r["pegged"]), (None, "PEGGED", None, True))
            self.assertAlmostEqual(r["dod_pct"], -0.65)
            self.assertFalse(r.get("polarity"))

    def test_a_broken_peg_and_a_floating_currency_are_scored(self):
        for e in self.engines:
            self.assertEqual(e["analyze"]("FX_IDC:USDHKD", series(7.8, QUIET + [9.0]), "")["move_state"], "RED")
            self.assertEqual(e["analyze"]("FX_IDC:USDKRW", series(1300, QUIET + [0.65]), "")["move_state"], "RED")

    def test_same_gauge_counts_once(self):
        for e in self.engines:
            a = series(100, QUIET + [0.3])
            inv = {"series": [{"date": o["date"], "value": 1 / o["value"]} for o in a["series"]]}
            rows = [e["analyze"](s, n, "") for s, n in (
                ("FX_IDC:USDKRW", a), ("FX_IDC:KRWUSD", inv), ("FX:USDKRW", a), ("ECONOMICS:USJC", series(200, QUIET + [1])),
                ("FRED:ICSA", series(200, QUIET + [1])), ("FRED:WFCDA", series(7, QUIET + [2])), ("1/FRED:WFCDA", series(1 / 7, QUIET + [-2])))]
            kept = [r["symbol"] for r in e["one_vote_each"](rows)]
            self.assertEqual(kept, ["FX_IDC:USDKRW", "ECONOMICS:USJC", "FRED:WFCDA"])
            self.assertEqual([r.get("same_as") for r in rows], [None, "FX_IDC:USDKRW", "FX_IDC:USDKRW", None, "ECONOMICS:USJC", None, "FRED:WFCDA"])
            self.assertFalse(any("_sig" in r for r in rows))


if __name__ == "__main__":
    unittest.main()
