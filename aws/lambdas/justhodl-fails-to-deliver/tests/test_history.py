"""Tests for the stock and fund fails since 2004 as a gauge (engine 1.3.0): ftd_history's arithmetic, then the layer on
the real table the SEC archive's bank built on 2026-12-06 (ops 7251: 439 archives, 5,659 settlement dates, counts
only - tests/fixtures/sec-ftd-joined.json.gz), then the handler. Run from run_tests.py."""
import gzip
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ftd_history as H  # noqa: E402


def table():
    with gzip.open(os.path.join(HERE, "fixtures", "sec-ftd-joined.json.gz"), "rt", encoding="utf-8") as handle:
        return json.load(handle)


_DOC = {}


def doc():
    if "d" not in _DOC:
        _DOC["d"] = H.desk(table(), "2026-12-06T17:00:00+00:00")
    return _DOC["d"]


class HistoryMeasures(unittest.TestCase):
    def test_the_month_leaves_out_its_two_highest_and_two_lowest_dates(self):
        flat = [1000] * 40
        self.assertEqual(H.averages(flat)[-1], 1000)
        self.assertEqual(H.averages(flat)[:14], [None] * 14)                 # fifteen dates are needed
        spike = list(flat)
        spike[-1] = 3108                                                     # the day after a bank holiday (12 November 2026)
        spike[-7] = 2500
        self.assertEqual(H.averages(spike)[-1], 1000)
        surge = flat[:-3] + [1500, 1500, 1500]                               # three dates in a row do move it
        self.assertAlmostEqual(H.averages(surge)[-1], (15 * 1000 + 1500) / 16)
        gaps = [None] * 10 + [10] * 30
        self.assertEqual(H.averages(gaps)[24], 10)
        self.assertIsNone(H.averages(gaps)[20])

    def test_normal_is_the_middle_of_the_year_before_the_month(self):
        values = [100] * 250 + [900] * 20
        normal = H.normals(values)
        self.assertEqual(normal[-1], 100)                                    # the month itself is not in its own normal
        self.assertIsNone(H.normals([100] * 140)[139])                       # half a year before the month is needed
        self.assertEqual(H.normals([100] * 150)[149], 100)

    def test_the_rank_is_the_share_of_five_years_that_were_lower(self):
        avg = [float(i % 100) for i in range(600)] + [200.0, 50.0, -1.0]
        rank = H.ranks(avg)
        self.assertIsNone(rank[499])
        self.assertEqual((rank[600], rank[601], rank[602]), (100, 49, 0))          # 300 of the 601 before it were lower
        long = [1.0] * 1300 + [0.5] * 1300 + [0.9]
        self.assertEqual(H.ranks(long)[-1], 100)                             # the years before the last five no longer count

    def test_the_steps_of_an_alarm(self):
        L = H.level_of
        self.assertEqual([L(x, 50, 300) for x in (0.9, 1.24, 1.25, 1.49, 1.5, 1.99, 2.0, 5.0)], [0, 0, 1, 1, 2, 2, 3, 3])
        self.assertEqual((L(1.1, 95, 300), L(1.09, 99, 300), L(1.25, 100, 300), L(1.2, 100, 300)), (1, 0, 2, 1))     # a slow climb, by the five-year rank
        self.assertEqual((L(1.74, 65, 21), L(1.74, 65, 25), L(2.5, 100, 10)), (0, 2, 0))                             # a handful of securities is not an alarm
        self.assertIsNone(L(None, 50, 300))
        self.assertEqual(L(1.3, None, None), 0)
        self.assertEqual([L(x, 50, 2e9, "usd") for x in (1.4, 1.5, 2.0, 3.0)], [0, 1, 2, 3])
        self.assertEqual((L(1.3, 96, 2e9, "usd"), L(1.6, 100, 2e9, "usd"), L(3.5, 100, 5e8, "usd")), (1, 2, 0))

    def test_stretches_join_when_less_than_a_week_apart(self):
        dates = ["d%03d" % i for i in range(40)]
        values = [100] * 40
        m = {"level": [0] * 5 + [1] * 3 + [0] * 4 + [2] * 2 + [0] * 8 + [1] * 2 + [0] * 16, "x": [1.0] * 5 + [1.3] * 3 + [1.0] * 4 + [1.6, 1.5] + [1.0] * 8 + [1.26] * 2 + [1.0] * 16, "rank": [50] * 40}
        runs = H.stretches(dates, values, m)
        self.assertEqual([(r["from"], r["to"], r["dates"], r["level"], r["peak_x"]) for r in runs], [("d005", "d013", 9, 2, 1.6), ("d022", "d023", 2, 1, 1.26)])
        self.assertEqual([r["open"] for r in H.stretches(dates, values, {"level": [0] * 38 + [1, 1], "x": [1.0] * 38 + [1.3, 1.3], "rank": [50] * 40})], [True])


class HistoryOnTheRealRecord(unittest.TestCase):
    def test_the_record(self):
        d = doc()
        self.assertEqual((d["contract"], d["layer"], d["first"], d["last"], len(d["dates"]), d["files"]), ("fails-to-deliver-history.v1", "market-history", "2004-03-22", "2026-11-13", 5659, 439))
        self.assertEqual([s["key"] for s in d["series"]], ["n10k", "n", "n5", "n13", "new", "n100k", "n1m", "sh10k", "usd"])
        self.assertTrue(all(len(v) == 5659 for v in d["cols"].values()))
        at = d["dates"].index("2008-09-16")
        self.assertEqual((d["cols"]["n"][at - 1], d["cols"]["n"][at], d["cols"]["n10k"][at - 1], d["cols"]["n10k"][at]), (None, 11316, 3357, 3450))   # all securities: only from the date the SEC lists them
        top = max(range(5659), key=lambda i: d["cols"]["n10k"][i])
        self.assertEqual((d["dates"][top], d["cols"]["n10k"][top]), ("2008-09-22", 4198))            # the most securities ever failing: the Monday after Lehman week
        self.assertEqual(next(dt for dt, v in zip(d["dates"], d["cols"]["usd"]) if v is not None), "2007-04-09")
        self.assertEqual([s["from"] for s in d["series"] if s["key"] in ("n", "n13", "usd")], ["2008-09-16", "2004-04-07", "2007-04-09"])
        self.assertNotIn("cusip", json.dumps(d).lower())

    def test_the_newest_date(self):
        d = doc()
        now = d["now"]
        self.assertEqual(now["n10k"], {"date": "2026-11-13", "value": 1491, "change": -1617, "avg": 1121.3, "normal": 1143.0, "x": 0.98, "rank": 69, "level": "normal"})
        self.assertEqual((now["n"]["value"], now["n5"]["value"], now["n13"]["value"], now["new"]["value"], now["n1m"]["value"]), (7583, 171, 41, 488, 70))
        self.assertEqual(d["headline"], {"date": "2026-11-13", "level": "normal", "of": ["n10k", "n5", "n13"], "above_normal": []})
        # the day after Veterans Day 3,108 securities failed (two days' trades settle together): the month's level did not move
        at = d["dates"].index("2026-11-12")
        self.assertEqual((d["cols"]["n10k"][at], d["measured"]["n10k"]["level"][at], d["measured"]["new"]["level"][at]), (3108, "0", "0"))

    def test_the_alarms_fall_on_the_stress_the_record_knows(self):
        d = doc()
        by = {}
        for a in d["alarms"]:
            by.setdefault(a["series"], []).append(a)
        pick = lambda s, year: [(a["from"], a["to"], a["level"], a["peak_x"]) for a in by[s] if a["from"][:4] == year]  # noqa: E731
        self.assertEqual(pick("n10k", "2020"), [("2020-11-30", "2021-04-14", 2, 1.39), ("2020-03-11", "2020-07-17", 2, 1.73)])
        self.assertEqual(pick("n10k", "2007"), [("2007-11-21", "2007-12-12", 1, 1.13), ("2007-08-07", "2007-09-10", 2, 1.28), ("2007-05-16", "2007-07-19", 1, 1.2)])
        self.assertEqual(pick("n5", "2020")[-1], ("2020-03-11", "2020-07-23", 3, 2.19))
        self.assertEqual([a[2] for a in pick("n13", "2020")], [2, 3])
        self.assertEqual(pick("n13", "2008")[0][:3], ("2008-06-10", "2008-09-26", 2))                 # fails not clearing, before the close-out rule
        self.assertEqual(pick("n13", "2025"), [])                                                    # 51 securities against 29 is not an alarm
        self.assertEqual({s: len(v) for s, v in by.items()}, {"n10k": 12, "n": 3, "n5": 16, "n13": 6, "new": 17, "usd": 23})
        self.assertEqual(d["alarm_counts"]["n10k"], {"1": 9, "2": 3})
        self.assertFalse(any(a["open"] for a in d["alarms"]))
        self.assertEqual(max(float(x) for x in d["measured"]["n10k"]["x"] if x is not None), 1.73)   # the count has never doubled its own normal
        levels = d["measured"]["n10k"]["level"]
        self.assertEqual((len(levels), set(levels)), (5659, set("-012")))

    def test_each_named_stretch(self):
        d = doc()
        ep = {e["id"]: e for e in d["episodes"]}
        self.assertEqual(len(ep), 16)
        self.assertTrue(all(e["in_record"] for e in ep.values()))
        self.assertEqual(ep["lehman2008"]["series"]["n10k"], {"peak": 4198, "peak_date": "2008-09-22", "x": 1.04, "x_date": ep["lehman2008"]["series"]["n10k"]["x_date"], "level": 0})
        self.assertEqual((ep["mar2020"]["series"]["n10k"]["peak"], ep["mar2020"]["series"]["n10k"]["level"], ep["mar2020"]["series"]["n13"]["level"]), (1775, 2, 3))
        self.assertEqual((ep["aug2007"]["series"]["n10k"]["peak"], ep["aug2007"]["series"]["n10k"]["level"]), (3959, 2))
        self.assertEqual(ep["jul2008"]["series"]["n13"]["peak"], 1427)
        self.assertEqual([m["date"] for m in d["marks"]], ["2005-01-03", "2008-09-18", "2017-09-05", "2024-05-28"])
        self.assertEqual(d["rules"]["steps"]["securities"]["least_rise"], 25)

    def test_a_table_that_is_not_the_banks_is_refused(self):
        t = table()
        for broken in ({**t, "contract": "other"}, {**t, "dates": t["dates"][:500]}, {**t, "dates": list(reversed(t["dates"]))}):
            with self.assertRaises(ValueError):
                H.desk(broken, "2026-12-06T17:00:00+00:00")
        short = {**t, "cols": {**t["cols"], "n5": t["cols"]["n5"][:-1]}}
        with self.assertRaises(ValueError):
            H.desk(short, "2026-12-06T17:00:00+00:00")


class HistoryHandler(unittest.TestCase):
    def setUp(self):
        import run_tests as base
        self.base = base

    def bucket(self):
        db = self.base.bucket()
        with open(os.path.join(HERE, "fixtures", "sec-ftd-joined.json.gz"), "rb") as handle:
            db.objects["data/warm/sec-ftd-history/joined.json.gz"] = handle.read()
        return db

    def test_a_run_writes_the_long_record_and_the_desk_after_it(self):
        db = self.bucket()
        out = self.base.engine(db).lambda_handler({}, None)
        self.assertEqual((out["version"], out["market_history"]["ok"], out["market_history"]["first"], out["market_history"]["last"], out["market_history"]["dates"], out["market_history"]["level"]),
                         ("1.4.0", True, "2004-03-22", "2026-11-13", 5659, "normal"))
        self.assertLess(db.writes.index("data/fails-to-deliver/market-history.json"), db.writes.index("data/fails-to-deliver.json"))
        d = json.loads(db.objects["data/fails-to-deliver/market-history.json"])
        self.assertEqual((d["engine"], d["version"], d["kept_by"], d["table"], len(d["notes"])), ("justhodl-fails-to-deliver", "1.4.0", "justhodl-sec-ftd-history", "data/warm/sec-ftd-history/joined.json.gz", 8))
        self.assertEqual((d["quality"]["newest_date"], d["quality"]["archives"], d["quality"]["complete"], d["quality"]["half_months_not_listed_by_the_sec"]), ("2026-11-13", 439, True, []))
        self.assertLess(len(db.objects["data/fails-to-deliver/market-history.json"]), 1200000)
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        m = desk["market_history"]
        self.assertEqual((m["ok"], m["key"], m["first"], m["last"], m["dates"], m["level"], m["above_normal"]), (True, "data/fails-to-deliver/market-history.json", "2004-03-22", "2026-11-13", 5659, "normal", []))
        self.assertEqual(m["now"]["n10k"], {"value": 1491, "x": 0.98, "rank": 69, "level": "normal"})
        self.assertEqual(desk["history"]["prefix"], "data/fails-to-deliver/h/")                      # each symbol's own series is where it was

    def test_without_the_banks_table_the_desk_still_publishes_and_says_why(self):
        db = self.base.bucket()
        out = self.base.engine(db).lambda_handler({}, None)
        self.assertTrue(out["ok"])
        self.assertFalse(out["market_history"]["ok"])
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        self.assertEqual((desk["market_history"]["ok"], desk["market_history"]["key"]), (False, "data/fails-to-deliver/market-history.json"))
        self.assertIn("KeyError", desk["market_history"]["reason"])
        self.assertNotIn("data/fails-to-deliver/market-history.json", db.writes)

    def test_a_dry_run_builds_it_and_writes_nothing(self):
        db = self.bucket()
        out = self.base.engine(db).lambda_handler({"dry_run": True}, None)
        self.assertEqual((out["market_history"]["ok"], out["market_history"]["dates"]), (True, 5659))
        self.assertGreater(out["market_history"]["bytes"], 500000)
        self.assertEqual(db.writes, [])

    def test_a_record_that_stops_growing_is_said_to_be_late(self):
        db = self.bucket()
        L = self.base.engine(db)
        d, why = L.market_layer("2026-12-06T14:10:00+00:00")
        self.assertEqual((why, d["quality"]["days_old"], d["quality"]["late"]), (None, 23, False))
        d, why = L.market_layer("2027-01-20T14:10:00+00:00")
        self.assertEqual((d["quality"]["days_old"], d["quality"]["late"]), (68, True))
        db.objects["data/warm/sec-ftd-history/joined.json.gz"] = gzip.compress(json.dumps({"contract": "sec-ftd-history.v1", "dates": [], "cols": {}}).encode())
        d, why = L.market_layer("2026-12-06T14:10:00+00:00")
        self.assertIsNone(d)
        self.assertIn("ValueError", why)
