"""FRED's numbers from their publishers (Khalid, 2026-12-24): one covers for the other, and a reading that stopped matching never comes in."""
import unittest

import sources


class Direct(unittest.TestCase):
    def setUp(self):
        self.keep = sources.S.get, sources.fred, sources.DIRECT_ON
        sources.DIRECT_ON = True

    def tearDown(self):
        sources.S.get, sources.fred, sources.DIRECT_ON = self.keep

    def test_publisher_first_fred_beside_it(self):
        doc = {"ok": True, "source": "Agency", "obs": [["1980-01-01", 9.0], ["2026-01-02", 1.0], ["2026-01-03", 2.0]]}
        sources.S.get = lambda key, *a, **k: doc if key == "data/warm/direct/s/DGS10.json.gz" else None
        sources.fred = lambda sid, key, **k: [{"date": "2026-01-01", "value": "0.5"}, {"date": "2026-01-02", "value": "1.0"}, {"date": "2026-01-04", "value": "."}]
        self.assertEqual(([("2026-01-01", 0.5), ("2026-01-02", 1.0), ("2026-01-03", 2.0)], "Agency, FRED beside it"), sources.both("DGS10", "k"))
        self.assertEqual("FRED", sources.both("DGS2", "k")[1])
        doc["ok"] = False
        self.assertEqual(([("2026-01-01", 0.5), ("2026-01-02", 1.0)], "FRED"), sources.both("DGS10", "k"))

    def test_either_one_alone(self):
        def down(*a, **k):
            raise OSError("no answer")
        sources.fred = down
        sources.S.get = lambda key, *a, **k: {"ok": True, "source": "Agency", "obs": [["2026-01-02", 1.0]]}
        self.assertEqual(([("2026-01-02", 1.0)], "Agency"), sources.both("DGS10", "k"))
        sources.S.get = lambda key, *a, **k: None
        self.assertRaises(OSError, sources.both, "DGS10", "k")


if __name__ == "__main__":
    unittest.main()
