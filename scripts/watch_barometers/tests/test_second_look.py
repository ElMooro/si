"""The second look at the missing tickers: what a stand-in counts, and when a newly listed share may be shown."""
import unittest

import numpy as np

import grid as G
import model as M
import stands


class SecondLook(unittest.TestCase):
    def test_duration_of_a_par_bond(self):
        self.assertAlmostEqual(float(stands.bondlife(4.0, 10)), 8.176, places=2)
        self.assertLess(float(stands.bondlife(8.0, 10)), float(stands.bondlife(4.0, 10)))
        self.assertEqual(stands.legs("bondlife(TVC:US07Y,8)", G), ["TVC:US07Y"])
        self.assertIn("US07Y", stands.words("calc", "bondlife(TVC:US07Y,8)"))

    def test_a_new_listing_shows_and_an_ended_scrap_does_not(self):
        x = np.full(500, np.nan)
        x[-6:] = 10
        self.assertTrue(M.enough(x))
        y = np.full(500, np.nan)
        y[100:140] = 10
        self.assertFalse(M.enough(y))
        z = np.full(500, np.nan)
        z[-1] = 7
        self.assertFalse(M.enough(z))

    def test_every_line_reads(self):
        seen = set()
        for ln in stands.SECOND.strip().split("\n"):
            how, row, src = ln.split(None, 2)
            self.assertIn(how, ("same", "px", "near", "fund", "calc"))
            self.assertNotIn(row, seen)
            seen.add(row)
            self.assertTrue(stands.legs(src, G))


if __name__ == "__main__":
    unittest.main()
