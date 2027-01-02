"""Tests for justhodl-plumbing-sources: the two readers (plumbing_parse) on the files as their publishers served them on
2026-12-06 (ops 7258: the New York Fed's Reserve Demand Elasticity workbook, the Federal Reserve Board's three
daylight-overdraft files), and the bank end to end on an in-memory bucket with a made-up publisher.
Deployed first on 2026-12-06. Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import unittest
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lambda_function as L  # noqa: E402
import plumbing_parse as P  # noqa: E402
import xlsx_min  # noqa: E402

FX = os.path.join(HERE, "fixtures")
RDE = open(os.path.join(FX, "rde.xlsx"), "rb").read()
DLOD = gzip.open(os.path.join(FX, "psr_dlod.txt.gz"), "rb").read()
PEAK_Q = gzip.open(os.path.join(FX, "psr_dlodpeakqtr.txt.gz"), "rb").read()
AVG_Q = gzip.open(os.path.join(FX, "psr_dlodavgqtr.txt.gz"), "rb").read()
PUBLISHED = {P.RDE_URL: RDE, P.DLOD_URL: DLOD, P.DLOD_PEAK_Q_URL: PEAK_Q, P.DLOD_AVG_Q_URL: AVG_Q}


class Bucket:
    def __init__(self):
        self.objects, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            e = Exception("NoSuchKey")
            e.response = {"Error": {"Code": "NoSuchKey"}}
            raise e
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)


def publisher(files=None, asked=None):
    files = dict(PUBLISHED if files is None else files)

    def fetch(url):
        if asked is not None:
            asked.append(url)
        if url not in files:
            raise ValueError("HTTP 404")
        return files[url]
    return fetch


class Workbook(unittest.TestCase):
    def test_reads_sheets_strings_and_dates(self):
        book = xlsx_min.workbook(RDE)
        self.assertIn("chart data", book)
        head = next(r for r in book["chart data"] if r and r[0] == "Date")
        self.assertEqual(head[1], "Elasticity - 50th percentile (main)")
        self.assertEqual(xlsx_min.serial_date(40198.0), "2010-01-20")
        self.assertIsNone(xlsx_min.serial_date("x"))
        self.assertIsNone(xlsx_min.serial_date(3.5))

    def test_not_a_workbook_is_refused(self):
        with self.assertRaises(ValueError):
            xlsx_min.workbook(b"<html>moved</html>")
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("xl/workbook.xml", '<workbook xmlns="%s"><sheets/></workbook>' % xlsx_min.NS["m"])
        with self.assertRaises(ValueError):
            xlsx_min.workbook(buf.getvalue())


class Elasticity(unittest.TestCase):
    def test_the_published_workbook(self):
        r = P.read_rde(RDE)
        self.assertEqual((len(r["dates"]), r["dates"][0], r["dates"][-1]), (725, "2010-01-20", "2026-11-16"))
        self.assertEqual([r["cols"][k][0] for k in ("p2_5", "p16", "p50", "p84", "p97_5")], [-5.656335, -4.369168, -3.244024, -2.172346, -0.646839])
        i = r["dates"].index("2019-09-16")                      # the week of the repo spike: the whole band below zero
        self.assertLess(r["cols"]["p97_5"][i], 0)
        self.assertAlmostEqual(r["cols"]["p50"][i], -1.34, places=1)
        self.assertLess(r["cols"]["p84"][-1], 0)                 # 16 November 2026: two thirds of the estimates below zero
        self.assertGreater(r["cols"]["p97_5"][-1], 0)
        self.assertTrue(r["updated"].startswith("Updated on November 16"))
        self.assertIn("Reserve Demand Elasticity", r["cite"])

    def test_a_changed_layout_stops_the_reader(self):
        with self.assertRaises(ValueError):
            P.read_rde(b"not a workbook")
        book = xlsx_min.workbook(RDE)
        self.assertEqual(len([c for c in next(r for r in book["chart data"] if r and r[0] == "Date") if isinstance(c, str) and "percentile" in c]), 5)


class Overdrafts(unittest.TestCase):
    def test_the_published_two_week_file(self):
        d = P.read_dlod(DLOD.decode("latin-1"))
        self.assertEqual((len(d["dates"]), d["dates"][0], d["dates"][-1]), (847, "1994-04-27", "2026-09-30"))
        last = {k: v[-1] for k, v in d["cols"].items()}
        self.assertEqual((last["fees"], last["peak"], last["peak_funds"], last["peak_book"], last["avg"], last["coll_peak"], last["coll_peak_pct"]), (50.0, 9406.0, 1784.0, 8093.0, 418.0, 9364.0, 100.0))
        i = d["dates"].index("2008-10-08")                      # the most ever: the two weeks after the money-fund run
        self.assertEqual((d["cols"]["peak"][i], d["cols"]["avg"][i]), (275563.0, 105203.0))
        self.assertEqual(max(d["cols"]["peak"]), 275563.0)
        self.assertIsNone(d["cols"]["coll_peak"][i])             # not collected before 24 March 2011
        self.assertEqual(d["cols"]["coll_peak"][d["dates"].index("2011-06-01")], 25309.0)

    def test_the_quarterly_files(self):
        q = P.read_dlod_quarterly(PEAK_Q.decode("latin-1"))
        self.assertEqual((len(q["dates"]), q["dates"][0], q["dates"][-1]), (163, "1986-03-31", "2026-09-30"))
        self.assertEqual((q["cols"]["total"][-1], q["cols"]["collateralized"][-1], q["cols"]["collateralized"][0]), (7.9, 7.87, None))
        a = P.read_dlod_quarterly(AVG_Q.decode("latin-1"))
        self.assertEqual(a["cols"]["total"][-1], 0.35)

    def test_a_shifted_column_is_refused(self):
        text = DLOD.decode("latin-1")
        with self.assertRaises(ValueError):
            P.read_dlod("\n".join(line.replace("$", "$1 $", 1) if line[:2].isdigit() else line for line in text.split("\n")))
        with self.assertRaises(ValueError):
            P.read_dlod("\n".join(text.split("\n")[:60]))
        swapped = "\n".join((lambda t: " ".join([t[0], t[1], t[5], t[3], t[4], t[2]] + t[6:]))(line.split()) if line[:2].isdigit() and len(line.split()) > 10 else line for line in text.split("\n"))
        with self.assertRaises(ValueError):
            P.read_dlod(swapped)


class Bank(unittest.TestCase):
    def test_first_run_writes_both_documents_and_their_originals(self):
        s3, asked = Bucket(), []
        out = L.run(s3, publisher(asked=asked), log=lambda *_: None, pause=0)
        self.assertTrue(out["ok"])
        self.assertEqual(asked, [P.RDE_URL, P.DLOD_URL, P.DLOD_PEAK_Q_URL, P.DLOD_AVG_Q_URL])
        rde = json.loads(s3.objects[L.RDE_KEY])
        self.assertEqual((rde["contract"], rde["n"], rde["last"], rde["publisher"]), ("plumbing-source.v1", 725, "2026-11-16", "Federal Reserve Bank of New York"))
        self.assertIn("Terms of Use at newyorkfed.org", rde["attribution"])
        dl = json.loads(s3.objects[L.DLOD_KEY])
        self.assertEqual((dl["n"], dl["first"], dl["quarterly"]["peak"]["dates"][0], dl["quarterly"]["average"]["cols"]["total"][-1]), (847, "1994-04-27", "1986-03-31", 0.35))
        self.assertEqual(s3.objects[L.ORIGINAL % "rde.xlsx"], RDE)
        self.assertEqual(s3.objects[L.ORIGINAL % "psr_dlod.txt"], DLOD)
        state = json.loads(s3.objects[L.STATE])
        self.assertEqual({k: (v["ok"], v["n"]) for k, v in state["sources"].items()}, {"reserve-demand-elasticity": (True, 725), "daylight-overdrafts": (True, 847)})

    def test_an_unchanged_source_is_not_written_again(self):
        s3 = Bucket()
        L.run(s3, publisher(), log=lambda *_: None, pause=0)
        s3.puts.clear()
        out = L.run(s3, publisher(), log=lambda *_: None, pause=0)
        self.assertEqual(s3.puts, [L.STATE])
        self.assertEqual([v["changed"] for v in out["sources"].values()], [False, False])

    def test_a_dry_run_writes_nothing(self):
        s3 = Bucket()
        out = L.run(s3, publisher(), dry=True, log=lambda *_: None, pause=0)
        self.assertEqual((s3.puts, out["dry_run"], [v["written"] for v in out["sources"].values()]), ([], True, [False, False]))

    def test_one_source_failing_keeps_what_is_held_and_the_other_goes_on(self):
        s3 = Bucket()
        L.run(s3, publisher(), log=lambda *_: None, pause=0)
        held = s3.objects[L.RDE_KEY]
        files = dict(PUBLISHED)
        files[P.RDE_URL] = b"<html>temporarily unavailable</html>"
        out = L.run(s3, publisher(files), log=lambda *_: None, pause=0)
        self.assertFalse(out["ok"])
        self.assertEqual((out["sources"]["reserve-demand-elasticity"]["ok"], out["sources"]["reserve-demand-elasticity"]["held_to"], out["sources"]["daylight-overdrafts"]["ok"]), (False, "2026-11-16", True))
        self.assertEqual(s3.objects[L.RDE_KEY], held)
        state = json.loads(s3.objects[L.STATE])["sources"]["reserve-demand-elasticity"]
        self.assertEqual((state["ok"], state["n"], state["last"]), (False, 725, "2026-11-16"))

    def test_a_file_a_tenth_shorter_is_refused(self):
        s3 = Bucket()
        L.run(s3, publisher(), log=lambda *_: None, pause=0)
        state = json.loads(s3.objects[L.STATE])
        state["sources"]["daylight-overdrafts"]["n"] = 1000
        s3.objects[L.STATE] = json.dumps(state).encode()
        out = L.run(s3, publisher(), log=lambda *_: None, pause=0)
        self.assertIn("refused", out["sources"]["daylight-overdrafts"]["error"])

    def test_no_contact_string_and_one_honest_client_name(self):
        for name in ("lambda_function.py", "plumbing_parse.py", "xlsx_min.py"):
            text = open(os.path.join(HERE, "..", "source", name), encoding="utf-8").read()
            self.assertNotIn("\x40", text, name)
            self.assertNotIn("Mozilla", text, name)
        self.assertTrue(L.CLIENT.startswith("JustHodl-plumbing-sources/"))


if __name__ == "__main__":
    unittest.main(verbosity=1)
