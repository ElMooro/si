"""Tests for justhodl-borrow-desk: the reading cut from the borrow bank's table (bands, boards, history), and the engine
end to end on an in-memory bucket. The table is made up in the bank's own shape. Dry run on the real bank: ops 7291
(2026-12-07: 19,212 tickers, 11,463 named, boards 300 / 0 / 0 / 150 on the first session). Run: python run_tests.py"""
from datetime import datetime, timezone
import gzip
import io
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import borrow_desk as D  # noqa: E402
import lambda_function as L  # noqa: E402

AT = datetime(2026, 12, 8, 19, 50, tzinfo=timezone.utc)


def table(n=1200):
    """n tickers T0000.. with fees spread over every band; a few written by hand at the edges."""
    rows = {}
    for i in range(n):
        fee = [0.25, 0.4, 2.0, 7.5, 15.0, 30.0, 60.0, 140.0][i % 8] + i / 1000.0
        rows["T%04d" % i] = [round(fee, 4), round(3.88 - fee, 4), 1000 * (i + 1), 0, None, None, None, 1]
    rows["BIG"] = [0.25, 3.63, 10000000, 1, 0.0, 0.0, 0.0, 6]
    rows["HOT"] = [900.0, -896.12, 500, 0, 150.0, 700.0, -90.0, 6]
    rows["WARM"] = [40.0, -36.12, 20000, 0, 2.0, 12.0, -20.0, 6]
    rows["COOL"] = [12.0, -8.12, 300, 0, -1.0, -30.0, 400.0, 6]
    rows["TINY"] = [0.3, 3.58, 90000, 0, 0.01, 0.05, 1.0, 6]
    rows["NOFEE"] = [None, None, 800, 0, None, None, None, 1]
    return rows


def latest(rows=None, day="2026-12-08"):
    rows = rows or table()
    fees = sorted(v[0] for v in rows.values() if v[0] is not None)
    return {"schema": "borrow-latest.v1", "day": day, "asked_at": "2026-12-08T19:40:05Z", "sessions_held": 3, "rows": rows,
            "us": {"tickers": len(rows), "with_fee": len(fees), "fee_median": fees[len(fees) // 2], "fee_p90": fees[int(0.9 * len(fees))], "fee_p99": fees[int(0.99 * len(fees))],
                   "fee_over_10": sum(1 for f in fees if f > 10), "fee_over_50": sum(1 for f in fees if f > 50), "fee_over_100": sum(1 for f in fees if f > 100),
                   "capped": 1, "under_10k_shares": 12, "file_time_new_york": "2026-12-08 14:26:00", "stale": False}}


LISTING = {"results": [{"ticker": "HOT", "name": "Hot Corp", "type": "CS"}, {"ticker": "WARM", "name": "Warm Trust", "type": "ETF"}, {"ticker": "COOL", "name": "Cool ADR", "type": "ADRC"},
                       {"ticker": "BIG", "name": "Big Inc", "type": "CS"}, {"ticker": "T0001", "type": "XYZ"}, {"name": "no ticker"}]}


class NoSuchKey(Exception):
    pass


class Bucket:
    def __init__(self, objects=None):
        self.objects, self.puts = dict(objects or {}), []

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[Key] = Body
        self.puts.append((Key, kw))


def gz(doc):
    return gzip.compress(json.dumps(doc).encode())


class Reading(unittest.TestCase):
    def test_every_ticker_with_a_fee_falls_in_one_band(self):
        rows = table()
        b = D.bands(rows)
        self.assertEqual([x["label"] for x in b], ["under 1%", "1 to 5%", "5 to 10%", "10 to 25%", "25 to 50%", "50 to 100%", "over 100%"])
        self.assertEqual(sum(x["tickers"] for x in b), sum(1 for v in rows.values() if v[0] is not None))
        self.assertEqual(b[-1]["tickers"], 150 + 1)                       # the 140% family and HOT
        self.assertEqual(D.bands({"A": [1.0, 0, 1, 0], "B": [0.9999, 0, 1, 0], "C": [100.0, 0, 1, 0]})[1]["tickers"], 1)

    def test_the_boards_are_ordered_and_bounded_and_read_changes_on_five_sessions_when_held(self):
        made, basis = D.boards(table(), D.names_of(LISTING))
        self.assertEqual(basis, 5)
        self.assertEqual((len(made["dearest"]), made["dearest"][0][:4], made["dearest"][1][0]), (300, ["HOT", "Hot Corp", "stock", 900.0], "T1199"))
        self.assertEqual([r[0] for r in made["rising"]], ["HOT", "WARM"])                 # TINY's rise is under the floor on a fee under 1%
        self.assertEqual([r[0] for r in made["falling"]], ["COOL"])
        self.assertEqual((made["scarce"][0][0], made["scarce"][1][0], len(made["scarce"])), ("COOL", "HOT", 150))
        self.assertTrue(all(r[3] >= D.SCARCE_FEE and not r[6] for r in made["scarce"]))
        self.assertEqual(made["dearest"][0], ["HOT", "Hot Corp", "stock", 900.0, -896.12, 500, 0, 150.0, 700.0, -90.0, 6])
        self.assertEqual(len(D.COLUMNS), len(made["dearest"][0]))

    def test_with_two_sessions_the_change_is_read_on_one_and_with_one_there_is_none(self):
        rows = {t: v[:5] + [None, None] + v[7:] for t, v in table().items()}
        made, basis = D.boards(rows, {})
        self.assertEqual((basis, [r[0] for r in made["rising"]], [r[0] for r in made["falling"]]), (1, ["HOT", "WARM"], ["COOL"]))
        made, basis = D.boards({t: v[:4] + [None, None, None, 1] for t, v in table().items()}, {})
        self.assertEqual((basis, made["rising"], made["falling"], len(made["dearest"])), (None, [], [], 300))

    def test_names_and_classes_come_from_the_list_of_listings(self):
        names = D.names_of(LISTING)
        self.assertEqual((names["WARM"], names["COOL"], names["T0001"]), (("Warm Trust", "fund"), ("Cool ADR", "ADR"), (None, "xyz")))
        self.assertEqual(D.names_of(None), {})

    def test_the_history_keeps_one_row_a_day_in_order(self):
        us = latest()["us"]
        h = D.history([{"day": "2026-12-04", "tickers": 5}, {"day": "2026-12-08", "tickers": 1}, "junk"], "2026-12-08", us)
        self.assertEqual(([x["day"] for x in h], h[-1]["tickers"], h[-1]["over_100"]), (["2026-12-04", "2026-12-08"], us["tickers"], us["fee_over_100"]))
        self.assertEqual(len(D.history([{"day": "2025-%02d-%02d" % (m, d)} for m in range(1, 13) for d in range(1, 29)] * 2, "2026-12-08", us)), D.HISTORY_DAYS)


class Engine(unittest.TestCase):
    def bucket(self, **more):
        return Bucket(dict({L.LATEST: gz(latest()), L.LIST: gz(LISTING)}, **more))

    def test_a_run_publishes_an_excerpt_and_never_the_whole_table(self):
        s3 = self.bucket()
        out = L.run(s3, now=AT, log=lambda *_: None)
        self.assertEqual((out["ok"], out["day"], out["tickers"], out["boards"], out["written"]), (True, "2026-12-08", 1206, {"dearest": 300, "rising": 2, "falling": 1, "scarce": 150}, True))
        self.assertEqual([k for k, _ in s3.puts], ["data/borrow-desk.json"])
        doc = json.loads(s3.objects["data/borrow-desk.json"])
        self.assertEqual((doc["schema"], doc["columns"], [b["key"] for b in doc["boards"]]), ("borrow-desk.v1", D.COLUMNS, ["dearest", "rising", "falling", "scarce"]))
        self.assertNotIn("rows", doc)
        self.assertLess(doc["shown"]["tickers"], 0.4 * doc["shown"]["of"])
        self.assertEqual((doc["shown"]["of"], doc["market"]["named"], doc["history"], doc["history_from"])[:2], (1206, 4))
        self.assertEqual((len(doc["history"]), doc["history_from"], doc["change_basis_sessions"], doc["stale"], doc["sessions_held"]), (1, "2026-12-08", 5, False, 3))
        self.assertIn("not", doc["source"])
        self.assertNotIn("\x40", s3.objects["data/borrow-desk.json"].decode())

    def test_the_next_session_adds_a_day_and_an_unchanged_table_is_not_rewritten(self):
        s3 = self.bucket()
        L.run(s3, now=AT, log=lambda *_: None)
        out = L.run(s3, now=AT, log=lambda *_: None)
        self.assertEqual((out["written"], len(s3.puts)), (False, 1))
        s3.objects[L.LATEST] = gz(latest(day="2026-12-09"))
        out = L.run(s3, now=AT, log=lambda *_: None)
        self.assertEqual((out["written"], out["history_days"], json.loads(s3.objects["data/borrow-desk.json"])["history_from"]), (True, 2, "2026-12-08"))

    def test_without_the_list_of_listings_the_boards_still_stand_and_a_dry_run_writes_nothing(self):
        s3 = Bucket({L.LATEST: gz(latest())})
        out = L.run(s3, now=AT, dry=True, log=lambda *_: None)
        self.assertEqual((out["named"], out["written"], s3.puts, out["_document"]["names_from"]), (0, False, [], None))
        self.assertEqual(out["_document"]["boards"][0]["rows"][0][:3], ["HOT", None, None])

    def test_no_table_or_a_table_too_small_is_refused(self):
        with self.assertRaisesRegex(RuntimeError, "no table yet"):
            L.run(Bucket(), now=AT, log=lambda *_: None)
        with self.assertRaisesRegex(ValueError, "too few"):
            L.run(Bucket({L.LATEST: gz(latest(rows={"A": [1.0, 2.0, 5, 0, None, None, None, 1]}))}), now=AT, log=lambda *_: None)


if __name__ == "__main__":
    unittest.main(verbosity=1)
