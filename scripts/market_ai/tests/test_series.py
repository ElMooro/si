"""What was known on a day, and nothing later."""
import unittest

import series as Q


class Known(unittest.TestCase):
    def test_step_function_never_looks_ahead(self):
        s = Q.Series("x", "g", "n", "s", [("2020-01-31", 1.0), ("2020-02-29", 2.0)], lag=10)
        at = s.at([Q.dn("2020-02-09"), Q.dn("2020-02-10"), Q.dn("2020-03-09"), Q.dn("2020-03-10")])
        self.assertTrue(at[0] != at[0])
        self.assertEqual([1.0, 1.0, 2.0], list(at[1:]))

    def test_old_value_goes_blank_when_stale(self):
        s = Q.Series("x", "g", "n", "s", [("2020-01-31", 1.0)])
        self.assertTrue(s.at([Q.dn("2020-12-31")], stale=60)[0] != s.at([Q.dn("2020-12-31")], stale=60)[0])

    def test_month_label_is_its_last_day(self):
        self.assertEqual("2020-02-29", Q.ds(Q.dn("2020-02")))

    def test_growth_stays_inside_one_vintage(self):
        rows = [("2000-01-01", "2000-02-05", "2001-01-01", 100.0), ("2000-01-01", "2001-01-02", "9999-12-31", 50.0),
                ("2001-01-01", "2001-02-05", "2001-03-04", 55.0), ("2001-01-01", "2001-03-05", "9999-12-31", 56.0)]
        g = Q.vintage_growth(rows, 12)
        self.assertEqual(["2001-02-05", "2001-03-05"], [d for d, _ in g])
        self.assertAlmostEqual(10.0, g[0][1])
        self.assertAlmostEqual(12.0, g[1][1])

    def test_harvest_reads_the_usual_shapes(self):
        days = ["20%02d-0%d-01" % (y, m) for y in range(0, 20) for m in range(1, 5)]
        doc = {"weeks": days, "cols": {"a": [1.5] * len(days)}, "words": ["x"] * len(days)}
        self.assertEqual([("cols", "a")], [p for p, _ in Q.harvest(doc)])
        self.assertEqual(1, len(Q.harvest({"m": {d: 1.0 for d in days}})))
        self.assertEqual(1, len(Q.harvest({"curve": [[d, 2.0] for d in days]})))


if __name__ == "__main__":
    unittest.main()
