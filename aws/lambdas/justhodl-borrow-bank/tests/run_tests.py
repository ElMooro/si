"""Tests for justhodl-borrow-bank: the reader of the public file of shortable stocks, the tables cut from it, and the bank
end to end on an in-memory bucket with a made-up publisher. Every file here is written by the test in the shape the
publisher served on 2026-12-06 (ops 7287); no row of the publisher's own file is in the repository.
Run: python run_tests.py"""
from datetime import datetime, timezone
import gzip
import itertools
import json
import os
import string
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import borrow_parse as P  # noqa: E402
import lambda_function as L  # noqa: E402

ISIN, FIGI, CON = "ZZ0000000001", "BBG00ZZZZZZ1", "99900017"
HEAD = "#SYM|CUR|NAME|CON|ISIN|REBATERATE|FEERATE|AVAILABLE|FIGI|"


def row(sym, fee="0.2500", avail=">10000000", cur="USD"):
    try:
        rebate = "%.4f" % (3.88 - float(fee))
    except ValueError:
        rebate = "NA"
    return [sym, cur, "NAME OF " + sym, CON, ISIN, rebate, fee, avail, FIGI]


def make(rows, bof=("2026.12.07", "14:25:01"), eof=None, head=HEAD):
    lines = ["#BOF|%s|%s" % bof] + ([head] if head else []) + ["|".join(r) + "|" for r in rows]
    if eof != "none":
        lines.append("#EOF|%d" % (len(rows) if eof is None else eof))
    return ("\n".join(lines) + "\n").encode()


TICKERS = ["".join(t) for t in itertools.islice(itertools.product(string.ascii_uppercase, repeat=3), 8200)]


def market(fee="1.0000", extra=()):
    return [row(t, fee, "250000") for t in TICKERS] + list(extra)


class NoSuchKey(Exception):
    pass


class Bucket:
    def __init__(self):
        self.objects, self.puts = {}, []

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise NoSuchKey(Key)
        import io
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[Key] = Body
        self.puts.append((Key, kw))

    def doc(self, key):
        return json.loads(gzip.decompress(self.objects[key]))


def publisher(files):
    return lambda: (dict(files), {"host": "test"})


AT = datetime(2026, 12, 7, 19, 40, tzinfo=timezone.utc)          # 14:40 in New York


class Reader(unittest.TestCase):
    def test_a_whole_file_is_read_and_its_end_line_checked(self):
        doc = P.read(make([row("AAPL"), row("GME", "0.4136")]))
        self.assertEqual((doc["n"], doc["bof"]), (2, ["2026.12.07", "14:25:01"]))
        self.assertEqual(doc["columns"][:2], ["SYM", "CUR"])

    def test_a_file_cut_short_or_changed_in_shape_is_refused(self):
        with self.assertRaisesRegex(ValueError, "says 5 rows and 2"):
            P.read(make([row("AAPL"), row("GME")], eof=5))
        with self.assertRaisesRegex(ValueError, "no end line"):
            P.read(make([row("AAPL")], eof="none"))
        with self.assertRaisesRegex(ValueError, "no line of column names"):
            P.read(make([row("AAPL")], head=None))
        with self.assertRaisesRegex(ValueError, "FEERATE"):
            P.read(make([row("AAPL")], head="#SYM|CUR|NAME|CON|ISIN|REBATERATE|AVAILABLE|FIGI|"))

    def test_the_table_keeps_dollar_tickers_only_and_no_identifier(self):
        rows = [row("AAPL"), row("BRK B", "0.3000", "5100000"), row("BF.B"), row("049323AB4", "2.0"), row("0GT1", "1.0"), row("RY", "0.5", "1000", cur="CAD"),
                row("GME", "0.4136"), row("HTB", "NA", "1500"), row("NIL", "NA", "NA"), row("AAPL", "9.9"), ["SHORT", "USD", "X"], row("TOOLONG", "1.0")]
        table, left = P.us_table(P.read(make(rows)))
        self.assertEqual(sorted(table), ["AAPL", "BF.B", "BRK.B", "GME", "HTB"])
        self.assertEqual(table["AAPL"], [0.25, 3.63, 10000000, 1])
        self.assertEqual(table["BRK.B"], [0.3, 3.58, 5100000, 0])
        self.assertEqual(table["HTB"], [None, None, 1500, 0])
        self.assertEqual(left, {"not a ticker": 3, "not in dollars": 1, "no figures": 1, "named twice": 1, "short row": 1})
        text = json.dumps(table)
        for secret in (ISIN, FIGI, CON, "NAME OF"):
            self.assertNotIn(secret, text)

    def test_the_new_york_day_and_the_files_age(self):
        self.assertEqual(P.ny_day(datetime(2026, 12, 8, 3, 0, tzinfo=timezone.utc)), "2026-12-07")
        self.assertEqual(P.session_day(datetime(2026, 12, 8, 3, 0, tzinfo=timezone.utc)), "2026-12-07")
        self.assertEqual(P.session_day(datetime(2026, 12, 7, 4, 7, tzinfo=timezone.utc)), "2026-12-04")       # Sunday night in New York: Friday's standing
        self.assertEqual(P.session_day(datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc)), "2026-12-04")      # Saturday
        self.assertEqual(P.file_time(["2026.12.07", "14:25:01"]), "2026-12-07 14:25:01")
        self.assertEqual(P.file_age_hours(["2026.12.07", "14:25:01"], AT), 0.25)
        self.assertIsNone(P.file_age_hours(["soon", "x"], AT))
        self.assertEqual(P.month_before("2027-01"), "2026-12")


class Panel(unittest.TestCase):
    def test_a_day_is_added_in_order_replaced_when_repeated_and_padded_for_a_new_or_missing_ticker(self):
        p = P.panel_add(P.new_panel("2026-12"), "2026-12-07", {"A": [1.0, 2.0, 100, 0], "B": [5.0, -1.0, 50, 0]})
        p = P.panel_add(p, "2026-12-08", {"A": [1.5, 2.0, 90, 0], "C": [9.0, -5.0, 10, 0]})
        self.assertEqual(p["dates"], ["2026-12-07", "2026-12-08"])
        self.assertEqual((p["fee"]["A"], p["fee"]["B"], p["fee"]["C"]), ([1.0, 1.5], [5.0, None], [None, 9.0]))
        self.assertEqual(p["available"]["A"], [100, 90])
        p = P.panel_add(p, "2026-12-08", {"A": [1.7, 2.0, 80, 0]})
        self.assertEqual((p["dates"], p["fee"]["A"], p["fee"]["C"]), (["2026-12-07", "2026-12-08"], [1.0, 1.7], [None, None]))
        p = P.panel_add(p, "2026-12-04", {"A": [0.9, 2.0, 70, 0]})
        self.assertEqual((p["dates"][0], p["fee"]["A"]), ("2026-12-04", [0.9, 1.0, 1.7]))

    def test_changes_reach_back_one_and_five_sessions_across_the_month(self):
        before = P.new_panel("2026-11")
        for i, d in enumerate(("2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30")):
            before = P.panel_add(before, d, {"A": [1.0 + i, 0, 1000, 0]})
        panel = P.panel_add(P.new_panel("2026-12"), "2026-12-01", {"A": [6.0, 0, 800, 0]})
        table = {"A": [9.0, -5.12, 500, 0], "NEW": [2.0, 1.88, None, 0]}
        panel = P.panel_add(panel, "2026-12-02", table)
        rows = P.latest_rows("2026-12-02", table, panel, before)
        self.assertEqual(rows["A"], [9.0, -5.12, 500, 0, 3.0, 8.0, -50.0, 6])       # 9 - 6 a session ago; 9 - 1 five sessions ago; 500 against 1000
        self.assertEqual(rows["NEW"], [2.0, 1.88, None, 0, None, None, None, 1])
        with self.assertRaises(ValueError):
            P.latest_rows("2026-12-03", table, panel, before)


class Bank(unittest.TestCase):
    def test_a_run_keeps_the_originals_apart_and_cuts_tables_without_identifiers(self):
        s3 = Bucket()
        files = {"usa.txt": make(market(extra=[row("GMEZ", "32.5000", "4000"), row("BRK B")])), "canada.txt": make([row("RY", "0.5", "100", cur="CAD")])}
        out = L.run(s3, publisher(files), now=AT, log=lambda *_: None)
        self.assertTrue(out["ok"])
        self.assertEqual((out["day"], out["files"], out["us"]["tickers"], out["objects_written"]), ("2026-12-07", 2, 8202, 6))
        keys = sorted(s3.objects)
        self.assertEqual(keys, ["borrow-bank/_state.json.gz", "borrow-bank/original/canada/2026/2026-12-07.txt.gz", "borrow-bank/original/usa/2026/2026-12-07.txt.gz",
                                "borrow-bank/us/day/2026/2026-12-07.json.gz", "borrow-bank/us/latest.json.gz", "borrow-bank/us/panel/2026-12.json.gz"])
        for key, kw in s3.puts:
            self.assertFalse(key.startswith("data/"), key)
            self.assertFalse(key.endswith((".json", ".html")), key)
            self.assertEqual(kw.get("ContentType"), "application/gzip")
            self.assertNotIn("CacheControl", kw)
        self.assertEqual(gzip.decompress(s3.objects["borrow-bank/original/usa/2026/2026-12-07.txt.gz"]), files["usa.txt"])
        for key in keys:
            if "/original/" in key:
                continue
            text = gzip.decompress(s3.objects[key]).decode()
            for secret in (ISIN, FIGI, CON, "NAME OF"):
                self.assertNotIn(secret, text, key)
        latest = s3.doc("borrow-bank/us/latest.json.gz")
        self.assertEqual(latest["columns"], P.COLUMNS)
        self.assertEqual(latest["rows"]["GMEZ"], [32.5, -28.62, 4000, 0, None, None, None, 1])
        self.assertEqual(latest["rows"]["BRK.B"][:4], [0.25, 3.63, 10000000, 1])
        self.assertEqual((latest["us"]["fee_over_10"], latest["us"]["capped"], latest["us"]["under_10k_shares"], latest["us"]["stale"]), (1, 1, 1, False))
        self.assertEqual(latest["us"]["file_time_new_york"], "2026-12-07 14:25:01")
        self.assertEqual(s3.doc("borrow-bank/us/day/2026/2026-12-07.json.gz")["rows"]["GMEZ"], [32.5, -28.62, 4000, 0])

    def test_the_next_session_adds_a_column_and_the_change(self):
        s3 = Bucket()
        L.run(s3, publisher({"usa.txt": make(market(extra=[row("GMEZ", "32.5000", "4000")]))}), now=AT, log=lambda *_: None)
        nxt = datetime(2026, 12, 8, 19, 40, tzinfo=timezone.utc)
        out = L.run(s3, publisher({"usa.txt": make(market(extra=[row("GMEZ", "80.0000", "1000")]), bof=("2026.12.08", "14:26:00"))}), now=nxt, log=lambda *_: None)
        self.assertEqual(out["sessions_in_month"], 2)
        latest = s3.doc("borrow-bank/us/latest.json.gz")
        self.assertEqual(latest["rows"]["GMEZ"], [80.0, -76.12, 1000, 0, 47.5, None, None, 2])
        self.assertEqual(s3.doc("borrow-bank/_state.json.gz")["days"], ["2026-12-07", "2026-12-08"])
        self.assertIn("borrow-bank/us/day/2026/2026-12-08.json.gz", s3.objects)

    def test_a_dry_run_writes_nothing_and_a_shrunken_or_missing_file_is_refused(self):
        s3 = Bucket()
        out = L.run(s3, publisher({"usa.txt": make(market())}), now=AT, dry=True, log=lambda *_: None)
        self.assertEqual((out["dry_run"], out["objects_written"], s3.puts), (True, 0, []))
        with self.assertRaisesRegex(ValueError, "refused"):
            L.run(s3, publisher({"usa.txt": make([row("AAPL")])}), now=AT, log=lambda *_: None)
        with self.assertRaisesRegex(RuntimeError, "no usa.txt"):
            L.run(s3, publisher({"canada.txt": make([row("RY")])}), now=AT, log=lambda *_: None)
        L.run(s3, publisher({"usa.txt": make(market() + [row(a + "Q") for a in TICKERS[:4000]])}), now=AT, log=lambda *_: None)
        with self.assertRaisesRegex(ValueError, "where 12200 are held"):
            L.run(s3, publisher({"usa.txt": make(market())}), now=AT, log=lambda *_: None)

    def test_an_old_file_is_banked_and_marked_stale(self):
        s3 = Bucket()
        out = L.run(s3, publisher({"usa.txt": make(market(), bof=("2026.12.04", "17:00:00"))}), now=AT, log=lambda *_: None)
        self.assertTrue(out["us"]["stale"])
        self.assertGreater(out["us"]["file_age_hours"], 60)


class Ftp(unittest.TestCase):
    def test_the_second_host_is_asked_when_the_first_does_not_answer(self):
        files = {"usa.txt": b"U", "usa.txt.md5": b"0123456789abcdef0123456789abcdef  usa.txt\n", "japan.txt": b"J", "notes.dat": b"N"}
        asked = []

        class Fake:
            def __init__(self, host, timeout=None):
                asked.append(host)
                if host.startswith("ftp2"):
                    raise OSError("refused")

            def login(self, user, password):
                asked.append((user, password))

            def nlst(self):
                return sorted(files)

            def retrbinary(self, cmd, write):
                name = cmd.split(" ", 1)[1]
                if name not in files:
                    import ftplib
                    raise ftplib.error_perm("550 no such file")
                write(files[name])

            def quit(self):
                pass

        real, L.ftplib.FTP = L.ftplib.FTP, Fake
        try:
            got, meta = L.fetch()
        finally:
            L.ftplib.FTP = real
        self.assertEqual(asked, ["ftp2.interactivebrokers.com", "ftp3.interactivebrokers.com", ("shortstock", "")])
        self.assertEqual((got, meta), ({"japan.txt": b"J", "usa.txt": b"U"}, {"host": "ftp3.interactivebrokers.com"}))


if __name__ == "__main__":
    unittest.main(verbosity=1)
