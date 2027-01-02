"""justhodl-trend-turns: the turn rule, the breadth, the headline month and the document, on recorded real data.

The fixture is the month-by-month history of the long view's 141 series plus US recessions as the data proxy served it
on 2026-12-12 (ops 7620), cut to 1993 onward.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[3] / "aws" / "shared"))
import lambda_function as E  # noqa: E402
import tt_core as T  # noqa: E402

NOW = datetime(2026, 12, 12, 17, 15, tzinfo=timezone.utc)
RAW = json.loads(gzip.decompress((HERE / "fixtures" / "monthly_20261212.json.gz").read_bytes()))
DOC, _ = E.run(None, now=NOW, dry=True, raw=RAW, log=lambda *a: None)


class Core(unittest.TestCase):
    def test_monthly_and_fill(self):
        rows = T.monthly([["2024-01-05", 1], ["2024-01-20", 3], ["2024-04-01", "5"], ["bad", 1], ["2024-05-01", None]])
        self.assertEqual(rows, [["2024-01", 2.0], ["2024-04", 5.0]])
        self.assertEqual([r[1] for r in T.fill_gaps(rows)], [2.0, 2.0, 2.0, 5.0])
        self.assertEqual(T.monthly([["2024-01-05", 1], ["2024-01-31", 3]], last=True), [["2024-01", 3]])

    def test_turns_need_three_months(self):
        yc = [["2020-%02d" % i, v] for i, v in enumerate([1, 1, -1, 1, 1, 1, -1, -1, -1, -1], start=1)]
        marks = T.turns(yc)
        self.assertEqual([(m["m"], m["dir"], m["held"]) for m in marks], [("2020-07", "down", True)])
        fresh = T.turns(yc + [["2020-11", 2.0]])
        self.assertEqual(fresh[-1]["m"], "2020-11")
        self.assertFalse(fresh[-1]["held"])

    def test_industrial_production_turns_in_2008_and_2020(self):
        p = T.prepare({"how": "pct"}, RAW["FRED:INDPRO"])
        downs = [m["m"] for m in p["marks"] if m["dir"] == "down"]
        self.assertTrue(any(m.startswith("2008") for m in downs), downs)
        self.assertTrue(any(m.startswith("2019") or m.startswith("2020") for m in downs), downs)

    def test_good_sign(self):
        self.assertEqual(T.good_sign({"bad": "up"}), -1)
        self.assertEqual(T.good_sign({"bad": "none"}), 0)
        self.assertEqual(T.good_sign({}), 1)
        self.assertEqual(T.tone({"bad": "up"}, True), "bad")
        self.assertEqual(T.tone({"bad": "none"}, False), "down")


class Document(unittest.TestCase):
    def test_reads_every_series(self):
        self.assertEqual(DOC["measures_read"], 141)
        self.assertEqual(DOC["measures"][0]["key"], "spx")
        ms = [t["m"] for t in DOC["recent_turns"] if t["key"] != "spx"]
        self.assertEqual(ms, sorted(ms, reverse=True))

    def test_breadth_since_1996_with_recessions(self):
        b = DOC["breadth"]
        self.assertEqual(b[0]["m"], "1996-01")
        by = {r["m"]: r for r in b}
        self.assertEqual(by["2009-03"]["rec"], 1)
        self.assertEqual(by["2015-06"]["rec"], 0)
        # the economy's improving share sank in the 2008 slump and rebounded by late 2009
        self.assertLess(by["2008-10"]["econ"], 30)
        self.assertGreater(by["2009-10"]["econ"], 60)

    def test_headline_skips_thin_late_months(self):
        h = DOC["head"]
        self.assertEqual(h["month"], "2026-10")
        self.assertAlmostEqual(h["econ"], 64.8, places=1)
        self.assertEqual(h["reading"], "middling")
        self.assertEqual([p["m"] for p in h["partial"]], ["2026-11", "2026-12"])
        self.assertEqual(h["bucket"]["range"], "50 to 65%")

    def test_states_and_counts(self):
        states = {m["key"]: m["state"] for m in DOC["measures"]}
        self.assertEqual(states["spx"], "losing_steam")
        c = DOC["counts"]
        self.assertEqual(sum(1 for m in DOC["measures"] if m["state"] == "waiting" and not m["stale"]), c["waiting"])
        self.assertTrue(all(len(m["spark"]) <= E.SPARK for m in DOC["measures"]))

    def test_turns_by_month(self):
        t = {r["m"]: r for r in DOC["turns_by_month"]}
        bad_2008 = sum(r["bad"] for m, r in t.items() if m.startswith("2008"))
        good_2008 = sum(r["good"] for m, r in t.items() if m.startswith("2008"))
        self.assertGreater(bad_2008, good_2008)

    def test_json_safe(self):
        json.dumps(DOC, allow_nan=False)

    def test_signal_thresholds(self):
        class Tab:
            pass
        self.assertEqual(E.log_signal_if_new({"head": {"econ": 50.0, "month": "2026-10"}}, 600.0, table=Tab()), 0)
        self.assertEqual(E.log_signal_if_new({"head": {"econ": 70.0, "month": "2026-10"}}, None, table=Tab()), 0)


if __name__ == "__main__":
    unittest.main(verbosity=1)
