"""justhodl-national-stats: reading rules, selections and merging, on small invented tables (no network)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import ns_build as B  # noqa: E402
import ns_core as N  # noqa: E402
import ns_read as R  # noqa: E402


class Periods(unittest.TestCase):
    def test_codes(self):
        for code, want in {"2026M11": ("2026-11-01", "M"), "2026K3": ("2026-07-01", "Q"), "2026-Q3": ("2026-07-01", "Q"), "2026Q1": ("2026-01-01", "Q"), "1996": ("1996-01-01", "A"), "2026-11": ("2026-11-01", "M"),
                           "202611": ("2026-11-01", "M"), "2026H2": ("2026-07-01", "S"), "2026 Nov": ("2026-11-01", "M"), "November 2026": ("2026-11-01", "M"), "2026-12-21": ("2026-12-21", "D"), "2026 3Q": ("2026-07-01", "Q")}.items():
            self.assertEqual(N.period(code), want, code)
        self.assertIsNone(N.period("Total"))

    def test_numbers(self):
        self.assertEqual(N.num("1,234.5"), 1234.5)
        self.assertEqual(N.num("3,5"), 3.5)
        self.assertIsNone(N.num(".."))


class Choose(unittest.TestCase):
    def test_total_for_who_and_whole_for_short(self):
        got = N.choose([("sex", "Sex", ["1", "2", "T"], ["Men", "Women", "Total"]), ("m", "Measure", ["a", "b"], ["Index", "Change"]),
                        ("g", "Group", ["00"] + ["%02d.%d" % (i, i) for i in range(1, 50)], ["All items"] + ["x%d" % i for i in range(1, 50)])], 20)
        self.assertEqual(got["sex"], ["T"])
        self.assertEqual(got["m"], ["a", "b"])
        self.assertEqual(len(got["g"]), 10)
        self.assertIn("00", got["g"])

    def test_home_country_counts_as_the_total(self):
        self.assertEqual(N.choose([("REGION", "Region", ["1", "50"], ["Sydney", "Australia"])], 5, "Australia")["REGION"], ["50"])


class Read(unittest.TestCase):
    def test_jsonstat(self):
        doc = {"class": "dataset", "id": ["g", "Tid"], "size": [2, 3], "role": {"time": ["Tid"]}, "label": "CPI", "dimension": {
            "g": {"label": "Group", "category": {"index": ["a", "b"], "label": {"a": "All", "b": "Food"}}}, "Tid": {"category": {"index": {"2026M01": 0, "2026M02": 1, "2026M03": 2}}}},
            "value": [1, 2, 3, None, 5, 6]}
        s = N.jsonstat(doc, cat="prices", min_obs=1)
        self.assertEqual([x["id"] for x in s], ["a", "b"])
        self.assertEqual(s[1]["obs"], [["2026-02-01", 5.0], ["2026-03-01", 6.0]])

    def test_records_find_their_own_measures(self):
        rows = [{"date": "2026-0%d-01" % m, "division": d, "index": 100.0 + m} for m in range(1, 9) for d in ("overall", "01")]
        s = R._records(rows, {"t": "cpi", "c": "prices", "n": "Consumer price index"}, "date")
        self.assertEqual(sorted(x["id"] for x in s), ["cpi.index.01", "cpi.index.overall"])
        self.assertEqual(s[0]["freq"], "M")


class Bank(unittest.TestCase):
    PUB = {"slug": "x", "name": "Office", "country": "Norway", "link": "l", "terms": "t", "reads": []}

    def test_merge_keeps_what_did_not_come_and_older_dates(self):
        a, _ = B.merge({}, [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-01-01", 1.0], ["2025-02-01", 2.0]]},
                            {"id": "2", "name": "ppi", "unit": None, "freq": "M", "cat": "ppi", "obs": [["2025-01-01", 9.0]]}], self.PUB)
        b, st = B.merge(a, [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-02-01", 2.5], ["2025-03-01", 3.0]]}], self.PUB)
        self.assertEqual(b["series"][0]["obs"], [["2025-01-01", 1.0], ["2025-02-01", 2.5], ["2025-03-01", 3.0]])
        self.assertEqual((st["series"], st["fresh"]), (2, 1))
        self.assertEqual(b["series"][0]["name"], "Norway: Cpi")

    def test_same_answer_same_content(self):
        g = [{"id": "1", "name": "cpi", "unit": None, "freq": "M", "cat": "prices", "obs": [["2025-01-01", 1.0]]}]
        a, _ = B.merge({}, g, self.PUB)
        self.assertEqual(B.content(a), B.content(B.merge(a, g, self.PUB)[0]))


class Plans(unittest.TestCase):
    def test_every_read_has_a_reader_and_a_category(self):
        slugs = set()
        for p in B.plans():
            self.assertRegex(p["slug"], r"^ns-[a-z0-9-]+$")
            self.assertNotIn(p["slug"], slugs)
            slugs.add(p["slug"])
            self.assertTrue(p["reads"] and p["link"].startswith("https://") and p["terms"])
            for e in p["reads"]:
                self.assertIn(e["k"], R.READ)
                self.assertIn(e["c"], B.CATS, e)
                self.assertTrue(e["t"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
