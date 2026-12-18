"""bond war room 1.4: extra sovereign tenors from the scanner, banked as official-yields:{cc}-{n}y-tv (network-free)."""
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
import lambda_function as L  # noqa: E402


class _R:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class ExtraTenors(unittest.TestCase):
    def test_keys_skip_page_symbols(self):
        ks = L.extra_keys()
        self.assertIn("TR02Y", ks)
        self.assertIn("DE05Y", ks)
        self.assertNotIn("DE10Y", ks)
        self.assertNotIn("FR10Y", ks)
        self.assertEqual(L.extra_slug("TR02Y"), "tr-2y-tv")
        self.assertEqual(L.extra_slug("NO10Y"), "no-10y-tv")

    def test_bills_and_one_year(self):
        ks = L.extra_keys()
        for k in ("GB01Y", "IT03MY", "HK01MY", "JP03MY", "GB06MY"):
            self.assertIn(k, ks)
            self.assertEqual(ks[k], "TVC:" + k)
        self.assertEqual(L.extra_slug("IT03MY"), "it-3m-tv")
        self.assertEqual(L.extra_slug("GB01Y"), "gb-1y-tv")
        self.assertIn("3-month government bill yield", L.extra_title("IT03MY"))
        self.assertIn("UK 1Y government bill yield", L.extra_title("GB01Y"))
        self.assertIn("Turkey 2Y government bond yield", L.extra_title("TR02Y"))

    def test_scan_goes_out_in_chunks(self):
        calls = []

        def fake(req, timeout=None):
            calls.append(len(json.loads(req.data)["symbols"]["tickers"]))
            return _R(json.dumps({"data": [{"s": "TVC:GB03MY", "d": [4.2, 0, 0.01]}]}).encode())
        with patch.object(L.urllib.request, "urlopen", side_effect=fake):
            bank, n = L.tv_scan_extra({})
        self.assertTrue(all(c <= 200 for c in calls))
        self.assertEqual(sum(calls), len(L.extra_keys()))
        self.assertGreater(len(calls), 1)
        self.assertEqual(n, 1)
        self.assertIn("GB03MY", bank)

    def test_scan_banks_close_and_seeds_yesterday(self):
        rows = {"data": [{"s": "TVC:TR02Y", "d": [40.1, 0.5, 0.2]}, {"s": "TVC:NOPE", "d": [1, 1, 1]}, {"s": "TVC:DE05Y", "d": [None, 0, 0]}]}
        with patch.object(L.urllib.request, "urlopen", return_value=_R(json.dumps(rows).encode())):
            bank, n = L.tv_scan_extra({})
        self.assertEqual(n, 1)
        self.assertEqual(list(bank), ["TR02Y"])
        self.assertEqual(len(bank["TR02Y"]), 2)


if __name__ == "__main__":
    unittest.main()
