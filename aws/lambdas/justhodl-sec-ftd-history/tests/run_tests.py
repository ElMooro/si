"""Tests for justhodl-sec-ftd-history: the archive's parsing and counts (ftd_archive) on files shaped as the SEC
publishes them (ops 7249: six columns in every era, control lines present or absent, some members latin-1, three
monthly members in a quarterly archive, every balance listed from 16 September 2008), and the bank end to end on an
in-memory bucket with a made-up SEC. Deployed first on 2026-12-06. Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import time
import unittest
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import ftd_archive as A  # noqa: E402
import lambda_function as L  # noqa: E402

HEAD = "SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE"
FOLDER = "https://www.sec.gov/files/data/fails-deliver-data/"
OLD = "https://www.sec.gov/files/data/frequently-requested-foia-document-fails-deliver-data/"


def text(rows, trailer=True, head=HEAD):
    lines = [head] + ["%s|%s|%s|%d|%s|%s" % (d.replace("-", ""), c, s, q, s + " CORP", "." if p is None else p) for d, c, s, q, p in rows]
    if trailer:
        lines += ["Trailer record count %d" % len(rows), "Trailer total quantity of shares %d" % sum(r[3] for r in rows)]
    return "\r\n".join(lines) + "\r\n"


def archive(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, body in members:
            z.writestr(name, body if isinstance(body, bytes) else body.encode("utf-8"))
    return buf.getvalue()


def days(year, month, first, count):
    return ["%04d-%02d-%02d" % (year, month, first + i) for i in range(count)]


def month_rows(dates, level=20000):
    """Three securities: one failing every date at 20,000, one small, one that comes and goes."""
    rows = []
    for i, d in enumerate(dates):
        rows.append((d, "AAA000001", "STND", level, "10.00"))
        rows.append((d, "BBB000002", "SMAL", 500, "2.00"))
        if i % 2 == 0:
            rows.append((d, "CCC000003", "FLIP", 150000, "4.00"))
    return rows


def page(names):
    return "<html><body>%s<a href='/about'>about</a><a href='https://example.org/cnsfails202001a.zip'>elsewhere</a></body></html>" % "".join(
        "<a href='%s%s'>x</a>" % ((OLD if n.startswith("cnsp") else FOLDER).replace("https://www.sec.gov", ""), n) for n in names)


class Bucket:
    def __init__(self):
        self.objects, self.writes = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body if isinstance(Body, bytes) else bytes(Body)
        self.writes.append(Key)


class Sec:
    """A made-up sec.gov: the index page and the archives, counting what is asked."""

    def __init__(self, files):
        self.files, self.asked = dict(files), []

    def __call__(self, url, timeout=120):
        self.asked.append(url)
        if url == A.INDEX:
            return page(sorted(self.files, key=A.period)).encode("utf-8")
        return self.files[url.rsplit("/", 1)[-1]]


def world(halves=6):
    """Two quarterly archives and some half-month ones, each following the other."""
    files = {
        "cnsp_sec_fails_2009q1.zip": archive([("cnsp_sec_fails_200901.txt", text(month_rows(days(2009, 1, 5, 6)))),
                                              ("cnsp_sec_fails_200902.txt", text(month_rows(days(2009, 2, 2, 6)), trailer=False)),
                                              ("cnsp_sec_fails_200903.txt", text(month_rows(days(2009, 3, 2, 6))))]),
        "cnsp_sec_fails_2009q2.zip": archive([("cnsp_sec_fails_200904.txt", text(month_rows(days(2009, 4, 1, 6)))),
                                              ("cnsp_sec_fails_200905.txt", text(month_rows(days(2009, 5, 4, 6)))),
                                              ("cnsp_sec_fails_200906.txt", text(month_rows(days(2009, 6, 1, 6))))]),
    }
    for i in range(halves):
        month, half = 7 + i // 2, "ab"[i % 2]
        files["cnsfails2009%02d%s.zip" % (month, half)] = archive([("cnsfails2009%02d%s.txt" % (month, half), text(month_rows(days(2009, month, 1 if half == "a" else 16, 5))))])
    return files


class Parsing(unittest.TestCase):
    def test_a_file_stands_where_its_name_says(self):
        self.assertEqual(A.period("cnsp_sec_fails_2004q1.zip"), (2004, 1, 0, -1))
        self.assertEqual(A.period("cnsp_sec_fails_2009q2.zip"), (2009, 4, 0, -1))
        self.assertEqual(A.period("cnsfails200907a.zip"), (2009, 7, 1, -1))
        self.assertEqual(A.period("cnsfails202611b.zip"), (2026, 11, 2, -1))
        self.assertEqual(A.period("cnsfails201910a_0.zip"), (2019, 10, 1, 0))
        for bad in ("cnsfails1999a.zip", "cnsfails202613a.zip", "fails.zip", "cnsfails202611c.zip", "cnsp_sec_fails_2004q5.zip"):
            with self.assertRaises(ValueError):
                A.period(bad)

    def test_the_page_is_read_oldest_first_and_a_reissue_stands_for_its_period(self):
        names = ["cnsfails200907b.zip", "cnsp_sec_fails_2009q2.zip", "cnsfails200907a.zip", "cnsfails200908a_0.zip", "cnsp_sec_fails_2009q1.zip", "cnsfails200908b.zip", "cnsfails200908b_0.zip"]
        got = A.advertised(page(names))
        self.assertEqual([x["name"] for x in got], ["cnsp_sec_fails_2009q1.zip", "cnsp_sec_fails_2009q2.zip", "cnsfails200907a.zip", "cnsfails200907b.zip", "cnsfails200908a_0.zip", "cnsfails200908b_0.zip"])
        self.assertTrue(all(x["url"].startswith("https://www.sec.gov/files/") for x in got))        # the link elsewhere is not followed
        self.assertEqual(A.gaps(got), [])
        self.assertEqual(A.gaps(A.advertised(page(["cnsfails200907a.zip", "cnsfails200908b.zip"]))), ["2009-07b", "2009-08a"])
        with self.assertRaises(ValueError):
            A.advertised(page(["cnsp_sec_fails_2009q3.zip", "cnsfails200907a.zip"]))

    def test_a_member_is_read_as_published(self):
        rows = [("2009-07-01", "AAA000001", "STND", 20000, "10.00"), ("2009-07-01", "BBB000002", "SMAL", 500, None), ("2009-07-02", "AAA000001", "STND", 21000, ".5")]
        by_date, checked = A.read_member(text(rows).encode("utf-8"))
        self.assertEqual(by_date, {"2009-07-01": [("AAA000001", 20000, 10.0), ("BBB000002", 500, None)], "2009-07-02": [("AAA000001", 21000, 0.5)]})
        self.assertEqual((checked["rows"], checked["control"], checked["encoding"]), (3, "matches", "utf-8"))
        # no control lines (the SEC's September 2008 and spring 2009 members have none), and a latin-1 name
        body = text(rows, trailer=False).replace("STND CORP", "SOCIÉTÉ").encode("latin-1")
        by_date, checked = A.read_member(body)
        self.assertEqual((len(by_date), checked["control"], checked["encoding"]), (2, "absent", "latin-1"))

    def test_a_name_that_holds_the_separator_is_still_one_row(self):
        # 2004's files carry names such as "BAM| ENTMT INC" (ops 7250): seven fields, and the file's own count includes them
        body = HEAD + "\r\n20040901|AAA000001|BFUN|84455|BAM| ENTMT INC|.\r\n20040901|BBB000002|OKAY|20000|OKAY CORP|3.5\r\nTrailer record count 2\r\nTrailer total quantity of shares 104455\r\n"
        by_date, checked = A.read_member(body.encode())
        self.assertEqual(by_date, {"2004-09-01": [("AAA000001", 84455, None), ("BBB000002", 20000, 3.5)]})
        self.assertEqual((checked["rows"], checked["odd_lines"], checked["control"]), (2, 0, "matches"))

    def test_a_cut_or_altered_file_is_refused(self):
        rows = [("2009-07-01", "AAA000001", "STND", 20000, "10.00"), ("2009-07-02", "AAA000001", "STND", 21000, "10.00")]
        good = text(rows)
        with self.assertRaises(ValueError):
            A.read_member(good.replace("Trailer record count 2", "Trailer record count 3").encode())
        with self.assertRaises(ValueError):
            A.read_member(good.replace("|21000|", "|21001|").encode())
        with self.assertRaises(ValueError):
            A.read_member(text(rows, head="SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY|DESCRIPTION|PRICE").encode())
        with self.assertRaises(ValueError):
            A.read_member((HEAD + "\r\n").encode())
        junk = HEAD + "\r\n" + "\r\n".join(["not a row at all"] * 5) + "\r\n" + "20090701|AAA000001|STND|20000|X|1.0\r\n"
        with self.assertRaises(ValueError):
            A.read_member(junk.encode())

    def test_a_repeated_row_and_a_zero_balance_do_not_count(self):
        rows = [("2009-07-01", "AAA000001", "STND", 20000, "10.00"), ("2009-07-01", "AAA000001", "STND", 20000, "10.00"), ("2009-07-01", "BBB000002", "ZERO", 0, "3.00")]
        by_date, checked = A.read_member(text(rows).encode())
        self.assertEqual(by_date, {"2009-07-01": [("AAA000001", 20000, 10.0)]})
        self.assertEqual((checked["rows"], checked["repeated"], checked["zero_balances"]), (3, 1, 1))

    def test_a_quarterly_archive_joins_its_months(self):
        raw = world()["cnsp_sec_fails_2009q1.zip"]
        members, by_date = A.read_archive(raw)
        self.assertEqual([m["name"] for m in members], ["cnsp_sec_fails_200901.txt", "cnsp_sec_fails_200902.txt", "cnsp_sec_fails_200903.txt"])
        self.assertEqual([m["control"] for m in members], ["matches", "absent", "matches"])
        self.assertEqual(len(by_date), 18)
        twice = archive([("a.txt", text(month_rows(days(2009, 1, 5, 3)))), ("b.txt", text(month_rows(days(2009, 1, 7, 3))))])
        with self.assertRaises(ValueError):
            A.read_archive(twice)
        with self.assertRaises(ValueError):
            A.read_archive(b"not a zip")
        with self.assertRaises(ValueError):
            A.read_archive(archive([("%d.txt" % i, text(month_rows(days(2009, i + 1, 5, 2)))) for i in range(5)]))


class Counts(unittest.TestCase):
    def test_the_counts_of_a_date(self):
        by_date = {"2009-07-01": [("A", 9999, 5.0), ("B", 10000, 5.0), ("C", 100000, 2.0), ("D", 1000000, None), ("E", 2500000, 1.0)]}
        dates, cols, carry = A.summarise(by_date, {"B": 4, "C": 12, "D": 99, "X": 7}, before=500)
        self.assertEqual(dates, ["2009-07-01"])
        got = {k: v[0] for k, v in cols.items()}
        self.assertEqual((got["n"], got["n10k"], got["n100k"], got["n1m"]), (5, 4, 3, 2))
        self.assertEqual((got["new"], got["n5"], got["n13"]), (1, 3, 2))          # E is new; B reaches 5; C reaches 13; D stays capped
        self.assertEqual((got["sh"], got["sh10k"]), (3619999, 3610000))
        self.assertEqual((got["usd"], got["usd10k"], got["priced"], got["aside"]), (round(9999 * 5 + 10000 * 5 + 100000 * 2 + 2500000 * 1), 2750000, 4, 0))
        self.assertEqual(carry, {"B": 5, "C": 13, "D": 99, "E": 1})               # X left the list and A is under 10,000

    def test_a_run_is_counted_across_archives_and_cannot_be_told_at_the_start_of_the_record(self):
        first = {d: [("A", 20000, None), ("B", 500, None)] for d in days(2004, 3, 22, 6)}
        dates, cols, carry = A.summarise(first, None, before=0)
        self.assertEqual(cols["new"], [None, 0, 0, 0, 0, 0])
        self.assertEqual(cols["n5"], [None, None, None, None, 1, 1])
        self.assertEqual(cols["n13"], [None] * 6)
        self.assertEqual(cols["usd"], [None] * 6)                                  # the files of 2004 carry no price
        self.assertEqual(carry, {"A": 6})
        second = {d: [("A", 20000, None)] for d in days(2004, 4, 1, 8)}
        dates, cols, carry = A.summarise(second, carry, before=6)
        self.assertEqual(cols["n13"], [None] * 6 + [1, 1])
        self.assertEqual(cols["new"], [0] * 8)
        self.assertEqual(carry, {"A": 14})
        third = {"2004-04-12": [("A", 9000, None)], "2004-04-13": [("A", 20000, None)]}
        dates, cols, carry = A.summarise(third, carry, before=14)
        self.assertEqual((cols["n10k"], cols["new"], cols["n5"]), ([0, 1], [0, 1], [0, 0]))   # a date under 10,000 breaks the run

    def test_a_misprinted_price_is_set_aside_from_the_dollars(self):
        by_date = {d: [("A", 10000, 5.0)] for d in days(2026, 6, 1, 5)}
        by_date["2026-06-03"] = [("A", 10000, 5000.0)]                             # a thousand times its usual price
        dates, cols, _ = A.summarise(by_date, {}, before=900)
        self.assertEqual(cols["usd"], [50000, 50000, None, 50000, 50000])
        self.assertEqual(cols["aside"], [0, 0, 1, 0, 0])
        self.assertEqual(cols["n10k"], [1] * 5)                                    # the fail itself still counts

    def test_the_table_joins_files_that_follow_one_another(self):
        files = world(2)
        summaries, carry, before = [], None, 0
        for name in sorted(files, key=A.period):
            members, by_date = A.read_archive(files[name])
            dates, cols, carry = A.summarise(by_date, carry, before)
            before += len(dates)
            summaries.append(A.file_summary({"name": name, "url": FOLDER + name, "period": list(A.period(name)[:3])}, files[name], members, dates, cols, "2026-12-06T00:00:00Z", None))
        dates, cols, names = A.join(list(reversed(summaries)))
        self.assertEqual((len(dates), dates[0], dates[-1], names[0], names[-1]), (46, "2009-01-05", "2009-07-20", "cnsp_sec_fails_2009q1.zip", "cnsfails200907b.zip"))
        self.assertEqual(dates, sorted(set(dates)))
        self.assertTrue(all(len(cols[k]) == 46 for k in A.COLS))
        self.assertEqual(cols["n13"][11:14], [None, 1, 1])                         # STND has failed thirteen dates in a row on the thirteenth
        self.assertEqual(max(v for v in cols["n13"] if v is not None), 1)
        with self.assertRaises(ValueError):
            A.join(summaries + [summaries[-1]])
        row = A.ledger_row(summaries[0])
        self.assertEqual((row["dates"], row["rows"], row["control"]), (18, 45, "mixed"))

    def test_the_carry_file_reads_back(self):
        carry = {"B": 5, "A*9": 13}
        self.assertEqual(A.carry_read(A.carry_text(carry)), carry)
        self.assertEqual(A.carry_read(A.carry_text({})), {})


class Bank(unittest.TestCase):
    def setUp(self):
        self._min = L.MIN_FILES
        L.MIN_FILES = 4

    def tearDown(self):
        L.MIN_FILES = self._min

    def run_bank(self, db, sec, **kw):
        return L.run(db, sec, time.time() + 60, log=lambda *a: None, pause=0, **kw)

    def test_the_first_fill_then_a_day_with_nothing_new(self):
        db, sec = Bucket(), Sec(world(6))
        out = self.run_bank(db, sec)
        self.assertEqual((out["advertised"], out["held"], out["banked_now"], out["fetched_now"], out["asked"], out["complete"], out["partial"]), (8, 8, 8, 8, 9, True, False))
        self.assertEqual((out["first"], out["last"], out["dates"]), ("2009-01-05", "2009-09-20", 66))
        self.assertEqual(sorted(k for k in db.objects if k.startswith("data/")), [L.STATE, L.JOINED])
        self.assertEqual(len([k for k in db.objects if k.startswith("sec-ftd/original/")]), 8)
        self.assertEqual(len([k for k in db.objects if k.startswith("sec-ftd/summary/")]), 8)
        self.assertEqual(len([k for k in db.objects if k.startswith("sec-ftd/state/")]), 8)
        self.assertEqual(db.objects["sec-ftd/original/cnsfails200907a.zip"], sec.files["cnsfails200907a.zip"])       # as published, byte for byte
        table = json.loads(gzip.decompress(db.objects[L.JOINED]))
        self.assertEqual((table["contract"], table["files"], table["complete"], table["newest_file"]), ("sec-ftd-history.v1", 8, True, "cnsfails200909b.zip"))
        self.assertEqual(len(table["dates"]), 66)
        self.assertEqual(table["cols"]["n10k"][0], 2)
        state = json.loads(db.objects[L.STATE])
        self.assertEqual((state["banked"], state["advertised"], state["partial"], len(state["files"])), (8, 8, False, 8))
        self.assertEqual(state["files"]["cnsfails200907a.zip"]["carry_from"], "cnsp_sec_fails_2009q2.zip")
        # the next day: the page is asked, no archive is, the table is stamped again
        before = table["generated_at"]
        sec.asked, db.writes = [], []
        time.sleep(1.1)
        out = self.run_bank(db, sec)
        self.assertEqual((out["banked_now"], out["fetched_now"], out["asked"], sec.asked), (0, 0, 1, [A.INDEX]))
        self.assertEqual(sorted(db.writes), sorted([L.JOINED, L.STATE]))
        again = json.loads(gzip.decompress(db.objects[L.JOINED]))
        self.assertNotEqual(again["generated_at"], before)
        self.assertEqual((again["dates"], again["cols"]), (table["dates"], table["cols"]))

    def test_no_identifier_of_a_security_is_published(self):
        db, sec = Bucket(), Sec(world(4))
        self.run_bank(db, sec)
        for key, body in db.objects.items():
            if key.startswith("data/"):
                plain = gzip.decompress(body) if key.endswith(".gz") else body
                for mark in (b"AAA000001", b"BBB000002", b"CCC000003", b"cusip", b"CUSIP"):
                    self.assertNotIn(mark, plain, key)
        self.assertIn(b"AAA000001", gzip.decompress(db.objects["sec-ftd/state/cnsfails200907a.carry.gz"]))
        self.assertFalse(any(k.endswith((".json", ".html")) for k in db.objects if not k.startswith("data/")))      # nothing outside data/ is readable by name

    def test_a_long_fill_is_resumed_and_a_new_file_is_added(self):
        files = world(6)
        db, sec = Bucket(), Sec({k: v for k, v in files.items() if k != "cnsfails200909b.zip"})
        out = self.run_bank(db, sec, limit=3)
        self.assertEqual((out["held"], out["banked_now"], out["partial"], out["complete"], out["last"]), (3, 3, True, False, "2009-07-05"))
        out = self.run_bank(db, sec)
        self.assertEqual((out["held"], out["banked_now"], out["partial"], out["complete"]), (7, 4, False, True))
        whole = json.loads(gzip.decompress(db.objects[L.JOINED]))
        once = Bucket()
        self.run_bank(once, Sec({k: v for k, v in files.items() if k != "cnsfails200909b.zip"}))
        self.assertEqual(json.loads(gzip.decompress(once.objects[L.JOINED]))["cols"], whole["cols"])                 # resumed = done in one go
        sec.files["cnsfails200909b.zip"] = files["cnsfails200909b.zip"]
        sec.asked = []
        out = self.run_bank(db, sec)
        self.assertEqual((out["banked_now"], out["fetched_now"], out["held"], out["last"]), (1, 1, 8, "2009-09-20"))
        self.assertEqual(sec.asked, [A.INDEX, FOLDER + "cnsfails200909b.zip"])
        full = Bucket()
        self.run_bank(full, Sec(files))
        self.assertEqual(json.loads(gzip.decompress(full.objects[L.JOINED]))["cols"], json.loads(gzip.decompress(db.objects[L.JOINED]))["cols"])

    def test_a_reissued_archive_is_banked_again_from_there(self):
        files = world(4)
        db, sec = Bucket(), Sec(files)
        self.run_bank(db, sec)
        fixed = archive([("cnsfails200907b.txt", text(month_rows(days(2009, 7, 16, 5), level=30000) + [("2009-07-16", "DDD000004", "LATE", 50000, "1.00")]))])
        del sec.files["cnsfails200907b.zip"]
        sec.files["cnsfails200907b_0.zip"] = fixed
        sec.asked = []
        out = self.run_bank(db, sec)
        self.assertEqual((out["banked_now"], out["fetched_now"], out["held"]), (3, 1, 6))        # it and the two after it; only it is fetched
        self.assertEqual(sec.asked, [A.INDEX, FOLDER + "cnsfails200907b_0.zip"])
        state = json.loads(db.objects[L.STATE])
        self.assertEqual(state["superseded"], ["cnsfails200907b.zip"])
        table = json.loads(gzip.decompress(db.objects[L.JOINED]))
        at = table["dates"].index("2009-07-16")
        self.assertEqual(table["cols"]["n10k"][at], 3)

    def test_a_dry_run_writes_nothing(self):
        db, sec = Bucket(), Sec(world(4))
        out = self.run_bank(db, sec, dry=True)
        self.assertEqual((out["dry_run"], out["banked_now"], out["dates"], out["written"], db.writes), (True, 6, 56, [], []))

    def test_a_page_that_was_not_read_whole_stops_the_run(self):
        L.MIN_FILES = 400
        db, sec = Bucket(), Sec(world(4))
        with self.assertRaises(RuntimeError):
            self.run_bank(db, sec)
        self.assertEqual(db.writes, [])

    def test_a_date_repeated_from_the_archive_before_is_counted_once(self):
        # the SEC's March 2004 file ends on 1 April, the date its April file starts on (ops 7250)
        files = world(2)
        files["cnsfails200907b.zip"] = archive([("cnsfails200907b.txt", text(month_rows(days(2009, 7, 5, 4))))])     # 5 July is the last date of 07a
        db = Bucket()
        out = self.run_bank(db, Sec(files))
        self.assertEqual((out["held"], out["dates"], out["last"]), (4, 44, "2009-07-08"))
        table = json.loads(gzip.decompress(db.objects[L.JOINED]))
        self.assertEqual(table["dates"].count("2009-07-05"), 1)
        note = json.loads(db.objects[L.STATE])["files"]["cnsfails200907b.zip"]["repeats"]
        self.assertEqual([(x["date"], x["same"]) for x in note], [("2009-07-05", True)])
        summary = json.loads(gzip.decompress(db.objects["sec-ftd/summary/cnsfails200907b.sum.gz"]))
        self.assertEqual((summary["first"], summary["dates"][0]), ("2009-07-06", "2009-07-06"))
        # a repeat that differs is put on record, and the first reading stays
        files["cnsfails200907b.zip"] = archive([("cnsfails200907b.txt", text(month_rows(days(2009, 7, 5, 4), level=70000)))])
        db = Bucket()
        self.run_bank(db, Sec(files))
        note = json.loads(db.objects[L.STATE])["files"]["cnsfails200907b.zip"]["repeats"]
        self.assertEqual([(x["date"], x["same"], x["earlier_shares"] != x["shares"]) for x in note], [("2009-07-05", False, True)])
        # an archive that repeats many dates of the one before is not the SEC's habit: the run stops
        files["cnsfails200907b.zip"] = archive([("cnsfails200907b.txt", text(month_rows(days(2009, 7, 1, 9))))])
        db = Bucket()
        with self.assertRaises(ValueError):
            self.run_bank(db, Sec(files))
        self.assertNotIn("sec-ftd/summary/cnsfails200907b.sum.gz", db.objects)
        own, notes = A.repeated({"2009-07-05": [("A", 1, None)], "2009-07-06": [("A", 2, None)]}, None)
        self.assertEqual((sorted(own), notes), (["2009-07-05", "2009-07-06"], []))

    def test_only_the_sec_is_asked_and_the_client_is_not_shown(self):
        ask = L.client()
        with self.assertRaises(ValueError):
            ask("https://example.org/cnsfails202001a.zip")
        for name in ("lambda_function.py", "ftd_archive.py"):
            with open(os.path.join(HERE, "..", "source", name), encoding="utf-8") as handle:
                body = handle.read()
            self.assertNotIn(chr(64), body, name)                                  # no address is written in the engine
            self.assertEqual(body.count("edgar.USER_AGENT"), 1 if name == "lambda_function.py" else 0)
            self.assertNotIn("print(agent", body)


if __name__ == "__main__":
    unittest.main(verbosity=1)
