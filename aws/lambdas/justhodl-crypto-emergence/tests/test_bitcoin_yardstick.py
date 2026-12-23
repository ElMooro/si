"""Bitcoin is the yardstick: no strength against itself, and no score from one. Offline."""
import json
import sys
import types
import unittest
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def run():
    out = {}
    stubs = {n: types.ModuleType(n) for n in ("boto3", "managed_secret", "wl_fusion", "polygon_bankfirst")}
    stubs["boto3"].client = lambda *a, **k: types.SimpleNamespace(put_object=lambda **k: out.update(json.loads(k["Body"])))
    stubs["managed_secret"].managed_secret = lambda *a, **k: "x"
    stubs["wl_fusion"].block = lambda *_a: None
    stubs["polygon_bankfirst"].install = lambda: None
    saved = {n: sys.modules.get(n) for n in stubs}
    sys.modules.update(stubs)
    try:
        env = {"__name__": "emergence_under_test"}
        exec(compile(SRC.read_text(encoding="utf-8"), str(SRC), "exec"), env)
        fall = [100 * 0.997 ** i for i in range(400)]
        env["fetch"] = lambda t: (t, fall if t == "BTCUSD" else [v * 1.001 ** i for i, v in enumerate(fall)])
        env["lambda_handler"]()
    finally:
        for n, m in saved.items():
            sys.modules.pop(n) if m is None else sys.modules.__setitem__(n, m)
    return out


class Yardstick(unittest.TestCase):
    def test_bitcoin_has_no_relative_strength(self):
        coins = {c["ticker"]: c for c in run()["coins"]}
        b, e = coins["BTC"], coins["ETH"]
        self.assertEqual((b["rs_vs_btc_slope_pct"], b["rs_score"], b["stage"]), (0.0, None, "DECLINING"))
        self.assertLess(b["ret_3m_pct"], 0)
        self.assertTrue(0 <= b["emergence_score"] <= 100)
        self.assertGreater(e["rs_vs_btc_slope_pct"], 0)
        self.assertIsNotNone(e["rs_score"])


if __name__ == "__main__":
    unittest.main()
