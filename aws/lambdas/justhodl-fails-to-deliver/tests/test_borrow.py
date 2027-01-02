"""Tests for the borrow reading on the Fails to deliver desk (engine 1.4.0, 2026-12-07).

The owner: "Now add them to the corresponding engines". The desk reads the borrow bank's closed table through the shared
reader (aws/shared/borrow_read.py) and puts, beside each row ON ITS BOARDS, what the borrow costs and how many shares are
on offer; one new board lists the failing balances that are dear to borrow. The table of every symbol, the history files
and every other figure are as they were: the bank's table is never published."""
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import borrow_read as BR  # noqa: E402
import ftd_build as B  # noqa: E402
import run_tests as T  # noqa: E402


def row(symbol, shares, usd, kind="Stock"):
    return {"s": symbol, "n": symbol + " INC", "k": kind, "sh": shares, "px": 10.0, "usd": usd, "psh": shares, "chg": 0, "chg_usd": 0.0, "run": 3, "days": 3,
            "last": 9, "mx": shares, "mxd": 9, "a20": shares, "recs": 1}


TODAY = datetime.now(timezone.utc).date()             # the handler asks the clock: the table is dated against it
NEW, OLD = TODAY.isoformat(), (TODAY - timedelta(days=40)).isoformat()


def table(day=NEW, rows=None):
    rows = rows if rows is not None else {"STND": [42.5, -38.9, 1500, 0, 1.5, 12.0, -60.0, 9], "FUND": [0.25, 3.6, 10000000, 1, 0.0, 0.0, None, 9],
                                          "NEWB": [8.0, -4.2, 900000, 0, None, None, None, 1], "ELSE": [130.0, -126.0, 200, 0, 5.0, 40.0, -90.0, 9]}
    return gzip.compress(json.dumps({"engine": "justhodl-borrow-bank", "version": "1.0.0", "schema": "borrow-latest.v1", "day": day, "sessions_held": 9,
                                     "columns": list(BR.FIELDS), "us": {"tickers": len(rows), "fee_median": 1.2, "fee_over_10": 2, "fee_over_50": 1,
                                                                         "file_time_new_york": day + " 14:41:21"}, "rows": rows}).encode())


class Layer(unittest.TestCase):
    def setUp(self):
        self.rows = [row("AAA", 50000, 500000.0), row("BBB", 20000, 90000.0), row("CCC", 15000, 70000.0), row("DDD", 9000, 10.0), row("EEE", 30000, 1.0, "Fund"), row("GONE", 0, None)]
        self.fees = {"AAA": {"fee": 12.0, "available": 4000, "capped": False, "fee_5d": 3.0}, "BBB": {"fee": 75.0, "available": 100, "capped": False, "fee_5d": None},
                     "CCC": {"fee": 0.4, "available": 10000000, "capped": True, "fee_5d": 0.0}, "DDD": {"fee": 300.0, "available": 5, "capped": False, "fee_5d": 1.0},
                     "EEE": {"fee": None, "available": None, "capped": False, "fee_5d": None}}
        self.lists = B.boards(self.rows)

    def test_the_dear_board_is_failing_balances_of_the_threshold_size_costing_ten_percent_or_more_dearest_first(self):
        out, summary, shown = B.borrow_layer(self.rows, self.lists, self.fees.get)
        self.assertEqual([r["s"] for r in out["dear_to_borrow"]], ["BBB", "AAA"])            # DDD costs 300% but fails under 10,000 shares; CCC is cheap
        self.assertEqual((summary["failing_threshold_shares"], summary["with_a_reading"], summary["dear"], summary["very_dear"], summary["over_100"]), (4, 3, 2, 1, 0))
        self.assertEqual(summary["fee_median"], 12.0)
        self.assertEqual(summary["dear_usd"], 590000.0)
        self.assertEqual(summary["dear_listed"], 2)

    def test_every_board_row_with_a_reading_carries_it_and_a_row_without_one_carries_nothing(self):
        out, summary, shown = B.borrow_layer(self.rows, self.lists, self.fees.get)
        top = {r["s"]: r for r in out["largest_usd"]}
        self.assertEqual((top["AAA"]["bf"], top["AAA"]["ba"], top["AAA"]["bf5"]), (12.0, 4000, 3.0))
        self.assertNotIn("bc", top["AAA"])
        self.assertEqual((top["CCC"]["bf"], top["CCC"]["bc"]), (0.4, 1))
        self.assertNotIn("bf", top["EEE"])                                                # in the file with no figure: nothing is made up
        self.assertEqual(sorted(out), sorted(list(self.lists) + ["dear_to_borrow"]))
        for name in self.lists:
            self.assertEqual([r["s"] for r in out[name]], [r["s"] for r in self.lists[name]], name)   # order and membership as they were
        self.assertEqual(shown, ["AAA", "BBB", "CCC", "DDD"])
        self.assertEqual(summary["tickers_shown"], 4)

    def test_the_tables_rows_are_left_as_they_were(self):
        before = json.dumps(self.rows, sort_keys=True)
        B.borrow_layer(self.rows, self.lists, self.fees.get)
        self.assertEqual(json.dumps(self.rows, sort_keys=True), before)
        self.assertFalse(set(B.COLS) & {"bf", "ba", "bc", "bf5"})                          # the published table has no borrow column
        self.assertFalse(any("bf" in r for r in B.table(self.rows)["rows"] if isinstance(r, dict)))

    def test_the_dear_board_holds_its_whole_list_up_to_its_cap(self):
        many = [row("X%03d" % i, 20000 + i, 1000.0 + i) for i in range(B.BORROW_BOARD + 30)]
        out, summary, shown = B.borrow_layer(many, B.boards(many), lambda s: {"fee": 20.0, "available": 10, "capped": False, "fee_5d": None})
        self.assertEqual((summary["dear"], len(out["dear_to_borrow"]), summary["dear_listed"]), (B.BORROW_BOARD + 30, B.BORROW_BOARD, B.BORROW_BOARD))
        self.assertEqual(out["dear_to_borrow"][0]["s"], "X%03d" % (B.BORROW_BOARD + 29))       # same fee: the larger dollar balance first


class Handler(unittest.TestCase):
    def run_with(self, raw):
        db = T.bucket()
        if raw is not None:
            db.objects[BR.LATEST] = raw
        L = T.engine(db)
        L.BR = BR
        out = L.lambda_handler({}, None)
        return db, out, json.loads(db.objects["data/fails-to-deliver.json"])

    def test_the_desk_carries_the_reading_on_its_boards_and_nowhere_else(self):
        db, out, desk = self.run_with(table())
        note = desk["borrow"]
        self.assertTrue(note["ok"])
        self.assertEqual((note["day"], note["bank"], note["tickers_in_the_bank"]), (NEW, "justhodl-borrow-bank", 4))
        self.assertEqual((note["failing_threshold_shares"], note["with_a_reading"], note["dear"]), (3, 3, 1))      # STND, FUND, NEWB fail 10,000 or more
        self.assertEqual([r["s"] for r in desk["boards"]["dear_to_borrow"]], ["STND"])
        stnd = [r for r in desk["boards"]["largest_usd"] if r["s"] == "STND"][0]
        self.assertEqual((stnd["bf"], stnd["ba"], stnd["bf5"]), (42.5, 1500, 12.0))
        fund = [r for r in desk["boards"]["largest_usd"] if r["s"] == "FUND"][0]
        self.assertEqual((fund["bf"], fund["bc"]), (0.25, 1))
        whole = json.loads(db.objects["data/fails-to-deliver/table.json"])
        self.assertEqual(whole["cols"], list(B.COLS))
        self.assertNotIn("bf", whole["cols"])
        everything = b"".join(v for k, v in db.objects.items() if k.startswith("data/fails-to-deliver") and k != "data/fails-to-deliver.json")
        self.assertNotIn(b'"bf"', everything)                                             # the table, the histories, the state: no borrow figure
        self.assertNotIn(b"ELSE", json.dumps(desk["boards"]).encode())                     # a ticker of the bank that is on no board is not in the document
        self.assertEqual(out["borrow"]["ok"], True)
        self.assertEqual(desk["version"], "1.4.0")

    def test_without_the_table_the_desk_publishes_as_before_and_says_why(self):
        for raw in (None, b"not a table", table(day=OLD)):                       # absent, unreadable, weeks old
            db, out, desk = self.run_with(raw)
            self.assertFalse(desk["borrow"]["ok"])
            self.assertTrue(desk["borrow"]["why"])
            self.assertEqual(desk["boards"]["dear_to_borrow"], [])
            self.assertFalse(any("bf" in r for rows in desk["boards"].values() for r in rows))
            self.assertEqual([r["s"] for r in desk["boards"]["largest_usd"]], ["FUND", "STND", "TWIN"])     # as the desk lists them without the table

    def test_a_build_without_the_reader_still_publishes(self):
        db = T.bucket()
        L = T.engine(db)
        L.BR = None
        L.lambda_handler({}, None)
        desk = json.loads(db.objects["data/fails-to-deliver.json"])
        self.assertEqual((desk["borrow"]["ok"], desk["boards"]["dear_to_borrow"]), (False, []))

    def test_an_old_table_or_a_request_for_more_than_an_excerpt_is_refused(self):
        book = BR.parse(table(), today=TODAY + timedelta(days=1))
        self.assertTrue(book["ok"])
        self.assertFalse(BR.parse(table(), today=TODAY + timedelta(days=BR.STALE_DAYS + 1))["ok"])
        with self.assertRaises(ValueError):
            BR.excerpt(book, ["T%d" % i for i in range(BR.MOST + 1)])
        self.assertEqual(sorted(BR.excerpt(book, ["STND", "NOPE", "STND"])), ["STND"])


if __name__ == "__main__":
    unittest.main(verbosity=1)
