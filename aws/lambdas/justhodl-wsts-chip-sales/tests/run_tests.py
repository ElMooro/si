"""justhodl-wsts-chip-sales: the workbook reader, the chip sales reading, the chip cycle reading and the bank's run.

Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works". The fixture
is an excerpt (its header rows and the years 2020 to 2026) of WSTS's free Historical Billings Report workbook as ops
7455 read it on 2026-12-11, credited to WSTS; the .xlsx container is built here around those cells. WSTS figures may
not be sent to any online AI service (WSTS, 2026-12-11), and these tests check that the engine has no such path.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import unittest
import zipfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import wsts_book as W  # noqa: E402
import lambda_function as E  # noqa: E402

EXCERPT = json.loads((HERE / "fixtures" / "wsts_excerpt.json").read_text(encoding="utf-8"))
NOW = datetime(2026, 12, 11, 6, 10, tzinfo=timezone.utc)
LINK = "https://www.wsts.org/esraCMS/extension/media/f/WST/7923/WSTS-Historical-Billings-Report-Oct_2026.xlsx"
PAGE_HTML = ('<html><body><p><img alt="WSTS 3MMA Oct 2026 data - published Dec. 1, 2026" src="x.png"></p>'
             '<div class="dclinks"><a href="%s" class="clinks"><b>Historical Billings Report</b></a></div>'
             '<div class="dclinks"><a href="https://www.wsts.org/esraCMS/extension/media/f/WST/7924/WSTS-Monthly_data_-_3MMA_-_Oct_2026.pdf">pdf</a></div>'
             '<a href="https://example.com/other.xlsx">elsewhere</a></body></html>') % LINK


def col(i):
    s = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        s = chr(65 + r) + s
    return s


def xlsx(sheets):
    """A real .xlsx (shared strings, numeric cells) holding `sheets`: {name: [[cell, ...], ...]} with column A first."""
    strings, index = [], {}
    esc = lambda s: s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    def sid(text):
        if text not in index:
            index[text] = len(strings)
            strings.append(text)
        return index[text]

    xml_sheets = []
    for rows in sheets.values():
        out = []
        for r, row in enumerate(rows, 1):
            cells = []
            for c, val in enumerate(row):
                if val in ("", None):
                    continue
                ref = "%s%d" % (col(c), r)
                try:
                    float(val)
                    num = c > 0 or len(str(val)) == 4      # years in column A are numbers in WSTS's workbook too
                except ValueError:
                    num = False
                cells.append('<c r="%s"><v>%s</v></c>' % (ref, val) if num else '<c r="%s" t="s"><v>%d</v></c>' % (ref, sid(str(val))))
            out.append('<row r="%d">%s</row>' % (r, "".join(cells)))
        xml_sheets.append('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>%s</sheetData></worksheet>' % "".join(out))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("xl/workbook.xml", '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                   'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>%s</sheets></workbook>' % "".join(
                       '<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (esc(n), i + 1, i + 1) for i, n in enumerate(sheets)))
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">%s</Relationships>' % "".join(
            '<Relationship Id="rId%d" Target="worksheets/sheet%d.xml"/>' % (i + 1, i + 1) for i in range(len(sheets))))
        for i, body in enumerate(xml_sheets):
            z.writestr("xl/worksheets/sheet%d.xml" % (i + 1), body)
        z.writestr("xl/sharedStrings.xml", '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">%s</sst>' % "".join(
            "<si><t>%s</t></si>" % esc(s) for s in strings))
    return buf.getvalue()


RAW = xlsx(EXCERPT["sheets"])


class Memory:
    def __init__(self):
        self.data, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.data:
            err = Exception("NoSuchKey")
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        return {"Body": io.BytesIO(self.data[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.data[Key] = Body
        self.puts.append(Key)


class Site:
    def __init__(self, page=PAGE_HTML, book=RAW):
        self.page, self.book, self.asked, self.fail = page, book, [], set()

    def __call__(self, url, most):
        self.asked.append(url)
        if url in self.fail:
            raise E.Refused("status 503")
        if url == E.PAGE:
            return self.page.encode("utf-8")
        if url == LINK:
            return self.book
        raise E.Refused("status 404")


KOREA = {"month": "2026-11", "usd_bn": 17.3, "yoy_pct": 38.6, "trend": "quickening"}
TAIWAN = {"month": "2026-10", "yoy": 31.0, "yoy_3m": 29.5, "trend": "steady"}


class Reader(unittest.TestCase):
    def test_the_workbook_reads_into_five_regions_by_month(self):
        sheets = W.sheets_of(RAW)
        self.assertEqual(list(sheets), ["Monthly Data", "3MMA"])
        book = W.read(sheets, min_years=5)
        world = book["monthly"]["worldwide"]
        self.assertEqual(max(world), "2026-10")                   # November and December 2026 are not published yet
        self.assertEqual(min(world), "2020-01")
        self.assertEqual(world["2026-10"], 174493266.0)
        self.assertEqual(world["2025-10"], 71647272.0)
        self.assertNotIn("2026-11", book["mma3"]["worldwide"])     # WSTS writes 0 for a month not yet published
        self.assertAlmostEqual(book["mma3"]["worldwide"]["2026-10"], 182694985.33, places=1)
        self.assertEqual(book["checks"]["regions_add_up_except"], [])

    def test_a_workbook_of_another_layout_is_refused_not_misread(self):
        bad = {"Monthly Data": [["x"], ["", "Jan", "Feb"]]}
        with self.assertRaises(W.Shape):
            W.read(W.sheets_of(xlsx(bad)), min_years=1)
        with self.assertRaises(W.Shape):
            W.sheets_of(b"not a zip")
        short = {"Monthly Data": EXCERPT["sheets"]["Monthly Data"][:12]}
        with self.assertRaises(W.Shape):
            W.read(W.sheets_of(xlsx(short)), min_years=5)
        too_few = W.sheets_of(RAW)
        with self.assertRaises(W.Shape):                        # the live run asks for at least ten years
            W.read(too_few)

    def test_the_regions_must_add_up_to_worldwide(self):
        sheets = json.loads(json.dumps(EXCERPT["sheets"]))
        for row in sheets["Monthly Data"]:
            if row and row[0] == "Worldwide":
                row[1:13] = [str(float(v) * 1.2) if v else v for v in row[1:13]]
        with self.assertRaises(W.Shape):
            W.read(W.sheets_of(xlsx(sheets)), min_years=5)


class Reading(unittest.TestCase):
    def setUp(self):
        self.book = W.read(W.sheets_of(RAW), min_years=5)

    def test_the_reading_names_and_links_wsts_and_carries_the_ai_rule(self):
        doc = W.build(self.book, NOW.date(), "2026-12-11T06:10:00Z", workbook_url=LINK, korea=KOREA, taiwan=TAIWAN)
        src = doc["source"]
        self.assertEqual(src["publisher"], "World Semiconductor Trade Statistics (WSTS)")
        self.assertEqual(src["page"], "https://www.wsts.org/67/Historical-Billings-Report")
        self.assertEqual(src["workbook"], LINK)
        self.assertIn("WSTS", src["citation"])
        self.assertIn("online AI service", doc["ai_use"])
        self.assertEqual(doc["schema"], "wsts-chip-sales.v1")
        self.assertEqual((doc["month"], doc["months_behind"], doc["stale"]), ("2026-10", 2, False))

    def test_the_latest_figures_are_in_billions_of_dollars(self):
        doc = W.build(self.book, NOW.date(), "s")
        last = doc["latest"]
        self.assertEqual(last["worldwide_bn"], 174.493)
        self.assertEqual(last["worldwide_3mma_bn"], 182.695)
        self.assertAlmostEqual(last["worldwide_3mma_yoy_pct"], round((182694985.33333334 / 73113878 - 1) * 100, 2))
        self.assertEqual(last["ytd_months"], 10)
        self.assertEqual([r["name"] for r in last["regions"]], ["Americas", "Europe", "Japan", "Asia Pacific", "Worldwide"])
        self.assertEqual(last["regions"][-1]["share_pct"], 100.0)
        self.assertAlmostEqual(sum(r["share_pct"] for r in last["regions"][:4]), 100.0, delta=0.3)
        self.assertIsNotNone(last["worldwide_12m_yoy_pct"])

    def test_the_cycle_reads_level_and_direction(self):
        self.assertEqual(W.stage(20.0, 10.0), "growing faster")
        self.assertEqual(W.stage(20.0, 30.0), "growing, but slowing")
        self.assertEqual(W.stage(20.0, 19.0), "growing, steady")
        self.assertEqual(W.stage(-5.0, -10.0), "shrinking, but easing")
        self.assertEqual(W.stage(-15.0, -10.0), "shrinking faster")
        self.assertEqual(W.stage(-5.0, None), "shrinking")
        p = W.phases({"2024-01": -2.0, "2024-02": -4.0, "2024-03": 1.0, "2024-04": 6.0, "2024-05": 3.0})
        self.assertEqual([(x["kind"], x["months"], x["extreme_pct"]) for x in p], [("downturn", 2, -4.0), ("upturn", 3, 6.0)])
        doc = W.build(self.book, NOW.date(), "s")
        c = doc["cycle"]
        self.assertTrue(c["ok"])
        self.assertEqual(c["month"], "2026-10")
        self.assertEqual(c["phase"]["kind"], "upturn")
        self.assertEqual(c["phases"][-1]["end"], "2026-10")
        self.assertIn(c["direction"], ("quickening", "slowing", "steady"))

    def test_the_chip_cycle_counts_agreement_of_three_reads(self):
        doc = W.build(self.book, NOW.date(), "s", korea=KOREA, taiwan=TAIWAN)
        cc = doc["chip_cycle"]
        self.assertEqual([i["id"] for i in cc["inputs"]], ["wsts", "korea", "taiwan"])
        self.assertEqual(cc["agreement"]["growing"], 3)
        self.assertEqual(cc["verdict"], "expanding and gathering pace")             # all three growing; Korea and the excerpt's WSTS quickening, Taiwan steady
        split = W.chip_cycle({"ok": True, "month": "m", "growth_3mma_yoy_pct": 5.0, "direction": "quickening", "stage": "s"},
                             {"month": "m", "yoy_pct": 3.0, "trend": None}, {"month": "m", "yoy_3m": 9.0, "trend": "slowing"})
        self.assertEqual(split["verdict"], "expanding; the reads split on whether it is speeding up or slowing")
        self.assertTrue(cc["verdict"].startswith("expanding"))
        alone = W.build(self.book, NOW.date(), "s")["chip_cycle"]
        self.assertEqual(len(alone["inputs"]), 1)               # without the other banks WSTS still reads on its own
        mixed = W.chip_cycle({"ok": True, "month": "m", "growth_3mma_yoy_pct": 5.0, "direction": "slowing", "stage": "growing, but slowing"},
                             {"month": "m", "yoy_pct": -3.0, "trend": "slowing"}, None)
        self.assertTrue(mixed["verdict"].startswith("mixed"))
        down = W.chip_cycle({"ok": True, "month": "m", "growth_3mma_yoy_pct": -5.0, "direction": "quickening", "stage": "s"},
                            {"month": "m", "yoy_pct": -3.0, "trend": "quickening"}, None)
        self.assertEqual(down["verdict"], "contracting, but the decline is easing")


class Bank(unittest.TestCase):
    def go(self, s3, site, dry=False, now=NOW):
        logs = []
        out, doc = E.run(s3, site, now, dry=dry, log=logs.append, sleep=lambda s: None, korea=KOREA, taiwan=TAIWAN)
        return out, doc, logs

    def setUp(self):
        self._min = W.read.__defaults__
        W.read.__defaults__ = (5,)                                # the excerpt holds seven years; the live run asks ten

    def tearDown(self):
        W.read.__defaults__ = self._min

    def test_the_page_gives_the_workbook_and_its_publication_day(self):
        self.assertEqual(E.workbook_link(PAGE_HTML.encode()), (LINK, "2026-12-01"))
        self.assertEqual(E.workbook_link(b"<a href='https://evil.example/Historical-Billings-Report.xlsx'>x</a>"), (None, None))

    def test_first_run_downloads_keeps_the_original_privately_and_publishes(self):
        s3, site = Memory(), Site()
        out, doc, logs = self.go(s3, site)
        self.assertTrue(out["ok"] and out["downloaded_workbook"])
        self.assertEqual(site.asked, [E.PAGE, LINK])
        kept = [k for k in s3.data if k.startswith("wsts-bank/original/")]
        self.assertEqual(kept, ["wsts-bank/original/WSTS-Historical-Billings-Report-Oct_2026.xlsx.gz"])
        self.assertEqual(gzip.decompress(s3.data[kept[0]]), RAW)
        pub = json.loads(s3.data["data/wsts-chip-sales.json"])
        self.assertEqual((pub["month"], pub["source"]["published"], pub["source"]["workbook"]), ("2026-10", "2026-12-01", LINK))
        self.assertFalse(any(k.startswith("data/") and "original" in k for k in s3.data))

    def test_the_same_link_next_day_asks_wsts_once(self):
        s3, site = Memory(), Site()
        self.go(s3, site)
        site.asked.clear()
        out, doc, logs = self.go(s3, site, now=datetime(2026, 12, 12, 6, 10, tzinfo=timezone.utc))
        self.assertEqual((site.asked, out["requests"], out["downloaded_workbook"]), ([E.PAGE], 1, False))
        self.assertEqual(json.loads(s3.data["data/wsts-chip-sales.json"])["generated_at"], "2026-12-12T06:10:00Z")

    def test_a_silent_site_rebuilds_from_the_kept_workbook(self):
        s3, site = Memory(), Site()
        self.go(s3, site)
        site.fail = {E.PAGE}
        out, doc, logs = self.go(s3, site)
        self.assertTrue(out["ok"])
        self.assertTrue(any("did not answer" in p for p in doc["problems"]))
        self.assertEqual(doc["source"]["workbook"], LINK)

    def test_nothing_kept_and_nothing_answered_writes_nothing(self):
        s3, site = Memory(), Site()
        site.fail = {E.PAGE}
        out, doc, logs = self.go(s3, site)
        self.assertEqual((out["ok"], doc, s3.puts), (False, None, []))

    def test_a_changed_layout_keeps_the_last_good_reading(self):
        s3, site = Memory(), Site()
        self.go(s3, site)
        good = s3.data["data/wsts-chip-sales.json"]
        site.page = PAGE_HTML.replace("Oct_2026", "Nov_2026")
        site.book = xlsx({"Monthly Data": [["x"]]})
        new = LINK.replace("Oct_2026", "Nov_2026")
        site.__class__ = type("S", (Site,), {"__call__": lambda self, url, most: (self.asked.append(url) or (self.page.encode() if url == E.PAGE else self.book))})
        out, doc, logs = self.go(s3, site)
        self.assertFalse(out["ok"])
        self.assertEqual(s3.data["data/wsts-chip-sales.json"], good)
        self.assertIn(new, site.asked)

    def test_a_dry_run_writes_nothing(self):
        s3, site = Memory(), Site()
        out, doc, logs = self.go(s3, site, dry=True)
        self.assertEqual((s3.puts, out["written"], out["dry_run"], out["month"]), ([], 0, True, "2026-10"))


class NoOnlineAI(unittest.TestCase):
    """WSTS, 2026-12-11: its figures may not be sent to or processed by any online AI service."""

    def test_the_engine_has_no_ai_path_and_asks_only_wsts(self):
        for name in ("lambda_function.py", "wsts_book.py"):
            text = (HERE.parent / "source" / name).read_text(encoding="utf-8")
            code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
            imports = set(re.findall(r"^\s*(?:import|from)\s+([A-Za-z_][\w.]*)", code, re.M))
            imports |= set(re.findall(r"^\s+import\s+([A-Za-z_][\w.]*)", code, re.M))
            for bad in ("llm_router", "xai_voice", "openai", "anthropic", "bedrock", "groq", "google.generativeai", "page_ai"):
                self.assertFalse(any(i.startswith(bad) for i in imports), (name, bad))
            self.assertNotRegex(code, r"invoke_endpoint|bedrock-runtime|api\.openai|api\.anthropic|api\.x\.ai|generativelanguage|api\.groq|bigmodel|z\.ai")
        text = (HERE.parent / "source" / "lambda_function.py").read_text(encoding="utf-8")
        hosts = set(re.findall(r"https?://([a-z0-9.-]+)", text)) | set(re.findall(r"https?://([a-z0-9.-]+)", (HERE.parent / "source" / "wsts_book.py").read_text()))
        self.assertEqual(hosts - {"justhodl.ai", "schemas.openxmlformats.org"}, {"www.wsts.org"})   # the other is the .xlsx XML namespace, never asked
        self.assertIn('CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"', text)
        self.assertFalse(E.ORIGINAL.startswith("data/"))
        self.assertEqual(E.DOCUMENT, "data/wsts-chip-sales.json")


if __name__ == "__main__":
    unittest.main(verbosity=1)
