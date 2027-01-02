"""justhodl-rents-housing: the workbook reader on the bureau's real workbook, the arithmetic, the reading, the run.

tests/fixtures/bls-rent-research-workbook.json is the Bureau of Labor Statistics' research workbook as published on
2026-11-29, reduced to its sheets' rows and cells (ops 7316). The series are made here in the shapes the system's
store serves them, with the one hole the real price index has (no October 2025 index).
"""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
import ast
import gzip
import io
import json
import math
import sys
import unittest
import zipfile

SOURCE = Path(__file__).resolve().parents[1] / "source"
FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(SOURCE))
import lambda_function as L  # noqa: E402
import rent_workbook as W  # noqa: E402
import rents_housing as R  # noqa: E402

NOW = datetime(2026, 12, 7, 16, 40, tzinfo=timezone.utc)
BOOK = json.loads((FIXTURES / "bls-rent-research-workbook.json").read_text(encoding="utf-8"))


def xlsx(book):
    """The reduced workbook written back as a real .xlsx: texts as shared strings, figures as numbers."""
    shared, sheets = [], []
    for rows in book.values():
        body = []
        for r, row in enumerate(rows, 1):
            cells = []
            for c, text in enumerate(row):
                if text == "":
                    continue
                ref = chr(65 + c) + str(r)
                try:
                    float(text)
                    cells.append('<c r="%s"><v>%s</v></c>' % (ref, text))
                except ValueError:
                    if text not in shared:
                        shared.append(text)
                    cells.append('<c r="%s" t="s"><v>%d</v></c>' % (ref, shared.index(text)))
            body.append('<row r="%d">%s</row>' % (r, "".join(cells)))
        sheets.append('<worksheet xmlns="%s"><sheetData>%s</sheetData></worksheet>' % (W.MAIN, "".join(body)))
    esc = lambda t: t.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")          # noqa: E731
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("xl/workbook.xml", '<workbook xmlns="%s" xmlns:r="%s"><sheets>%s</sheets></workbook>' % (
            W.MAIN, W.REL, "".join('<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (name, i, i) for i, name in enumerate(book, 1))))
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">%s</Relationships>' % "".join(
            '<Relationship Id="rId%d" Type="%s/worksheet" Target="worksheets/sheet%d.xml"/>' % (i, W.REL, i) for i in range(1, len(book) + 1)))
        z.writestr("xl/sharedStrings.xml", '<sst xmlns="%s">%s</sst>' % (W.MAIN, "".join("<si><t>%s</t></si>" % esc(t) for t in shared)))
        for i, sheet in enumerate(sheets, 1):
            z.writestr("xl/worksheets/sheet%d.xml" % i, sheet)
    return buf.getvalue()


REAL = xlsx(BOOK)


def months(first, last):
    out, m = [], first
    while m <= last:
        out.append(m)
        m = R.month_add(m, 1)
    return out


def index(first, last, start, yearly, skip=()):
    """A monthly index growing `yearly` percent a year, as the store serves it: [[date, value], ...]."""
    step, v, rows = (1 + yearly / 100.0) ** (1 / 12.0), start, []
    for m in months(first, last):
        if m not in skip:
            rows.append([m + "-01", round(v, 3)])
        v *= step
    return rows


def store(last="2026-10", rent_yearly=3.0):
    """Every series the engine reads, in the store's shape. The price index has no 2025-10, as the real one."""
    hole = ("2025-10",)
    listed = months("2016-07", last)
    wave = lambda i: 1 + 0.25 * math.sin(2 * math.pi * (i % 12) / 12.0)          # noqa: E731
    weekly, d = [], date(2000, 1, 7)
    while d <= date(2026, 12, 3):
        weekly.append([d.isoformat(), round(6.0 + 1.2 * math.sin(d.toordinal() / 900.0), 2)])
        d += timedelta(days=7)
    quarters = [["%d-%02d-01" % (y, q * 3 - 2), round(7.0 + math.sin(y + q / 4.0), 1)] for y in range(1990, 2027) for q in (1, 2, 3, 4) if (y, q) <= (2026, 3)]
    return {
        "CUSR0000SEHA": index("1981-01", last, 100, rent_yearly, hole), "CUSR0000SEHC": index("1983-01", last, 100, 3.5, hole),
        "CUSR0000SAH1": index("1953-01", last, 30, 3.2, hole), "CPIAUCSL": index("1947-01", last, 22, 2.8, hole), "CUSR0000SA0L2": index("1947-01", last, 22, 2.5, hole),
        "RRVRUSQ156N": quarters, "RHVRUSQ156N": [[d, round(v / 5, 1)] for d, v in quarters],
        "USAUCSFRCONDOSMSAMID": index("2000-01", last, 120000, 4.0), "HPIPONM226S": index("1991-01", "2026-09", 100, 4.5), "CSUSHPISA": index("1987-01", "2026-09", 64, 4.2),
        "ACTLISCOUUS": [[m + "-01", round(1000000 * wave(i) * 1.01 ** (i / 12.0))] for i, m in enumerate(listed)],
        "NEWLISCOUUS": [[m + "-01", round(400000 * wave(i))] for i, m in enumerate(listed)],
        "PENLISCOUUS": [[m + "-01", round(380000 * wave(i))] for i, m in enumerate(listed)],
        "PRIREDCOUUS": [[m + "-01", round(1000000 * wave(i) * 1.01 ** (i / 12.0) * (0.20 + 0.001 * i))] for i, m in enumerate(listed)],
        "MEDDAYONMARUS": [[m + "-01", 50 + (i % 12) * 2 + i // 24] for i, m in enumerate(listed)],
        "MEDLISPRIUS": index("2016-07", last, 250000, 5.0), "MORTGAGE30US": weekly, "MSACSR": index("1963-01", last, 6.0, 0.0),
    }


class Memory:
    def __init__(self):
        self.data, self.writes = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.data:
            raise type("NoSuchKey", (Exception,), {})()
        return {"Body": io.BytesIO(self.data[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.data[Key] = Body
        self.writes.append(Key)

    def doc(self, key):
        raw = self.data[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def go(mem=None, series=None, workbook=REAL, dry=False, now=NOW):
    mem, series, asked = mem or Memory(), series if series is not None else store(), []

    def serve(sid):
        asked.append(sid)
        if sid not in series:
            raise OSError("not served")
        return [list(r) for r in series[sid]]

    def fetch(url):
        asked.append(url)
        if isinstance(workbook, Exception):
            raise workbook
        return workbook

    out = L.run(mem, serve=serve, fetch=fetch, now=now, dry=dry, log=lambda *a: None, sleep=lambda s: None)
    return mem, out, asked


class Workbook(unittest.TestCase):
    def test_the_bureaus_real_workbook_reads_as_two_quarterly_indexes(self):
        for source in (BOOK, REAL):
            out = W.parse(source)
            new, old = out["new_tenant"], out["all_tenant"]
            self.assertEqual((len(new), new[0]["quarter"], new[-1]["quarter"]), (83, "2005Q1", "2025Q3"))
            self.assertEqual((len(old), old[0]["quarter"], old[-1]["quarter"]), (104, "1999Q4", "2025Q3"))
            self.assertEqual(new[-1], {"quarter": "2025Q3", "index": 215.6, "low": -4.0, "high": 6.5, "change_published": 1.2, "yoy_pct": 1.26})
            self.assertEqual(old[-1], {"quarter": "2025Q3", "index": 208.728, "low": 2.7, "high": 3.2, "change_published": 2.9, "yoy_pct": 2.99})
            self.assertEqual(new[0]["yoy_pct"], None)                      # no index a year before the first quarter
            self.assertEqual(new[0]["change_published"], 1.5)              # the bureau's own figure is kept all the same
        self.assertEqual(W.parse(REAL), W.parse(BOOK))

    def test_the_printed_change_is_a_log_change_and_the_plain_percent_change_stands_beside_it(self):
        peak = next(r for r in W.parse(BOOK)["new_tenant"] if r["quarter"] == "2022Q2")
        self.assertEqual((peak["change_published"], peak["yoy_pct"]), (12.4, 13.18))
        for rows in W.parse(BOOK).values():
            for i in range(4, len(rows)):
                self.assertLess(abs(math.log(rows[i]["index"] / rows[i - 4]["index"]) * 100 - rows[i]["change_published"]), 0.06)

    def test_a_workbook_of_another_shape_is_refused(self):
        def changed(edit):
            book = json.loads(json.dumps(BOOK))
            edit(book)
            return book
        cases = {
            "no sheet": changed(lambda b: b.pop("R-CPI-NTR")),
            "header reads": changed(lambda b: b["R-CPI-NTR"][1].__setitem__(2, "R-CPI-NTR 1-quarter change")),
            "no header row": changed(lambda b: b["R-CPI-ATR"].__setitem__(1, ["Period", "x", "y", "z", "w"])),
            "does not follow": changed(lambda b: b["R-CPI-ATR"].pop(40)),
            "only": changed(lambda b: b.__setitem__("R-CPI-NTR", b["R-CPI-NTR"][:2] + b["R-CPI-NTR"][-25:])),
            "is not its index's": changed(lambda b: b["R-CPI-ATR"][60].__setitem__(2, "9.9")),
            "neither a number nor a dash": changed(lambda b: b["R-CPI-ATR"][60].__setitem__(1, "n/a")),
            "a gap": changed(lambda b: b["R-CPI-ATR"][60].__setitem__(1, "-")),
            "not an index with its bounds": changed(lambda b: b["R-CPI-ATR"][60].__setitem__(3, "99")),
        }
        for why, book in cases.items():
            with self.assertRaisesRegex(W.Shape, why):
                W.parse(book)
        with self.assertRaisesRegex(W.Shape, "not a workbook"):
            W.parse(b"<html>moved</html>")
        with self.assertRaisesRegex(W.Shape, "no sheet list"):
            buf = io.BytesIO()
            zipfile.ZipFile(buf, "w").writestr("hello.txt", "x")
            W.parse(buf.getvalue())

    def test_a_workbook_that_unpacks_too_large_is_not_opened(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("xl/workbook.xml", "0" * (W.MOST_BYTES + 1))
        with self.assertRaisesRegex(W.Shape, "more than expected"):
            W.sheets(buf.getvalue())


class Arithmetic(unittest.TestCase):
    def test_months_quarters_and_changes(self):
        self.assertEqual((R.month_add("2026-01", -1), R.month_add("2025-12", 13), R.months_between("2025-10", "2026-12")), ("2025-12", "2027-01", 14))
        self.assertEqual((R.quarter_of("2026-07"), R.quarter_add("2026Q1", -1), R.quarter_end_month("2025Q3")), ("2026Q3", "2025Q4", "2025-09"))
        flat = {m: 100 * 1.03 ** (i / 12.0) for i, m in enumerate(months("2020-01", "2026-10"))}
        self.assertEqual((R.yoy(flat, "2026-10"), R.pace(flat, "2026-10", 3), R.pace(flat, "2026-10", 6)), (3.0, 3.0, 3.0))
        self.assertEqual((R.yoy(flat, "2020-06"), R.pct(1, 0), R.pct(None, 1)), (None, None, None))
        self.assertEqual(R.monthly([["2026-01-02", 1], ["2026-01-09", 3], ["2026-02-06", "x"], ["2026-03-01", float("nan")]]), {"2026-01": 3})
        self.assertEqual(R.monthly([["2026-01-02", 1], ["2026-01-09", 3]], average=True), {"2026-01": 2.0})

    def test_a_one_month_hole_is_bridged_with_the_geometric_mean_and_named(self):
        series, bridged = R.bridge({"2025-09": 100.0, "2025-11": 104.04, "2025-12": 105.0, "2026-03": 110.0})
        self.assertEqual(bridged, ["2025-10"])
        self.assertAlmostEqual(series["2025-10"], 102.0, places=3)
        self.assertNotIn("2026-01", series)                                # a hole of two months is left a hole

    def test_the_trend_word_the_standing_and_the_rank_among_the_same_months(self):
        growth = {m: 3.0 for m in months("2026-01", "2026-06")}
        self.assertEqual(R.word(growth, "2026-06"), "steady")
        growth.update({"2026-04": 3.5, "2026-05": 3.5, "2026-06": 3.5})
        self.assertEqual(R.word(growth, "2026-06"), "quickening")
        growth.update({"2026-04": 2.5, "2026-05": 2.5, "2026-06": 2.5})
        self.assertEqual((R.word(growth, "2026-06"), R.word(growth, "2026-03")), ("slowing", None))
        self.assertEqual((R.standing(list(range(100)), 49), R.standing([1, 2, 3], 2), R.standing(list(range(100)), None)), (50.0, None, None))
        octobers = {"2021-10": 30.0, "2022-10": 31.0, "2023-10": 29.0, "2024-10": 33.0, "2025-09": 99.0}
        self.assertEqual(R.same_month_rank(octobers, "2022-10"), (2, 4))


class Reading(unittest.TestCase):
    def build(self, series=None, research=W.parse(BOOK), today=NOW.date()):
        table = store() if series is None else series
        by_id = {sid: key for key, (sid, *_rest) in R.SERIES.items()}
        return R.build({by_id[sid]: rows for sid, rows in table.items()}, research, today, "2026-12-07T16:40:00Z")

    def test_the_reading_names_each_figure_and_its_publisher(self):
        doc = self.build()
        self.assertTrue(doc["ok"])
        self.assertEqual((doc["schema"], doc["month"], doc["months_behind"], doc["stale"]), ("rents-housing.v1", "2026-10", 2, False))
        rent = doc["rents"]["price_index"]["rent"]
        self.assertEqual((rent["month"], rent["pace_3m_pct"], rent["pace_6m_pct"], rent["trend"]), ("2026-10", 3.0, 3.0, "steady"))
        self.assertEqual(rent["yoy_pct"], 3.0)
        self.assertEqual(doc["rents"]["price_index"]["oer"]["yoy_pct"], 3.5)
        self.assertEqual(doc["rents"]["shelter_less_all_items_pp"], 0.4)
        research = doc["rents"]["research"]
        self.assertEqual((research["quarter"], research["new_tenant"]["yoy_pct"], research["all_tenant"]["yoy_pct"], research["new_less_all_pp"]), ("2025Q3", 1.26, 2.99, -1.73))
        self.assertEqual((research["months_behind"], research["stale"]), (15, True))
        self.assertEqual(doc["rents"]["vacancy"]["quarter"], "2026Q3")
        listings = doc["housing"]["listings"]
        self.assertEqual(set(listings), {"active", "new", "pending", "price_cuts", "days_on_market", "asking_price"})
        self.assertEqual(listings["active"]["yoy_pct"], 1.0)
        active, cut = dict(store()["ACTLISCOUUS"])["2026-10-01"], dict(store()["PRIREDCOUUS"])["2026-10-01"]
        self.assertEqual(listings["price_cuts"]["share_pct"], round(100.0 * cut / active, 2))
        self.assertEqual((listings["price_cuts"]["rank_among_same_months"], listings["price_cuts"]["same_months"]), (1, 11))
        self.assertEqual(listings["asking_price"]["yoy_pct"], 5.0)
        self.assertEqual({k: v["yoy_pct"] for k, v in doc["housing"]["values"].items()}, {"zillow": 4.0, "fhfa": 4.5, "case_shiller": 4.2})
        self.assertEqual((doc["housing"]["values"]["zillow"]["month"], doc["housing"]["values"]["case_shiller"]["month"]), ("2026-10", "2026-09"))
        self.assertEqual((doc["housing"]["mortgage_rate"]["week"], doc["housing"]["mortgage_rate"]["days_old"]), ("2026-11-27", 10))
        # every publisher beside its series; the two that ask for credit and a link have them
        by = {s["key"]: s for s in doc["sources"]}
        self.assertEqual(list(by), ["bls", "bls_research", "census", "realtor", "zillow", "fhfa", "case_shiller", "freddie"])
        self.assertEqual((by["realtor"]["credit"], by["realtor"]["link"]), ("Realtor.com® Economic Research", "https://www.realtor.com/research/data/"))
        self.assertEqual((by["zillow"]["credit"], by["zillow"]["series"]), ("Zillow", ["USAUCSFRCONDOSMSAMID"]))
        self.assertEqual(sum(len(s["series"]) for s in doc["sources"] if s["key"] != "bls_research"), len(R.SERIES))
        self.assertIn("rent +3.0% on the year, on a bridged base (three-month pace +3.0%)", doc["headline"])
        text = json.dumps(doc).lower()
        for word in ("score", "signal", "regime", "buy", "sell", "forecast", "advice"):
            self.assertNotIn('"%s' % word, text, word)

    def test_a_change_measured_from_the_month_the_bureau_did_not_publish_is_marked(self):
        doc = self.build()
        rent = doc["rents"]["price_index"]["rent"]
        self.assertEqual((rent["bridged"], rent["bridged_months"], doc["bridged_months"]), (True, ["2025-10"], ["2025-10"]))
        self.assertTrue(any("published no price index for 2025-10" in n for n in doc["notes"]))
        marked = [r["m"] for r in doc["history"] if r.get("b")]
        self.assertEqual(marked, ["2025-10", "2026-01", "2026-10"])        # the month itself, three months on, a year on
        later = self.build(series=store(last="2026-11"))
        self.assertEqual((later["month"], later["rents"]["price_index"]["rent"]["bridged"]), ("2026-11", False))
        self.assertNotIn("bridged", later["headline"])

    def test_history_is_a_row_a_month_and_a_row_a_quarter(self):
        doc = self.build()
        self.assertEqual((doc["history"][0]["m"], doc["history"][-1]["m"], len(doc["history"])), ("2000-01", "2026-11", 323))
        self.assertEqual(set(doc["history"][-1]), {"m", "mort"})           # the weekly rate's current month: nothing else is published yet
        last = doc["history"][-2]
        self.assertEqual(set(last), {"m", "rent", "oer", "shelter", "cpi", "zillow", "active", "new", "pending", "ask", "rent3", "oer3", "cuts", "dom", "mort", "supply", "b"})
        self.assertNotIn("active", doc["history"][0])                      # listings start in 2016: no figure is made up before
        self.assertEqual(next(r for r in doc["history"] if r["m"] == "2017-07")["active"], 1.0)
        quarters = {r["q"]: r for r in doc["quarters"]}
        self.assertEqual((quarters["2022Q2"]["ntr"], quarters["2022Q2"]["ntr_lo"] < 12.4 < quarters["2022Q2"]["ntr_hi"]), (13.18, True))
        self.assertEqual((doc["quarters"][-1]["q"], "ntr" in doc["quarters"][-1], "vac" in doc["quarters"][-1]), ("2026Q3", False, True))
        self.assertLess(len(json.dumps(doc, separators=(",", ":"))), 120000)

    def test_without_the_price_indexs_rent_there_is_no_reading_and_the_rest_is_optional(self):
        table = store()
        table.pop("CUSR0000SEHA")
        doc = self.build(series=table)
        self.assertEqual((doc["ok"], "rent" in doc["why"], "rents" in doc), (False, True, False))
        table = {k: v for k, v in store().items() if not k.endswith("COUUS") and k not in ("MEDDAYONMARUS", "MEDLISPRIUS", "USAUCSFRCONDOSMSAMID")}
        doc = self.build(series=table, research=None)
        self.assertTrue(doc["ok"])
        self.assertEqual((doc["housing"]["listings"], doc["rents"]["research"], "zillow" in doc["housing"]["values"]), ({}, None, False))
        self.assertEqual([s["key"] for s in doc["sources"]], ["bls", "census", "fhfa", "case_shiller", "freddie"])
        self.assertTrue(any(n.startswith("Not read this time: ") and "ACTLISCOUUS" in n for n in doc["notes"]))
        self.assertIn("home values +4.5% (housing agency index)", doc["headline"])

    def test_an_old_newest_month_is_called_stale(self):
        doc = self.build(today=date(2027, 4, 2))
        self.assertEqual((doc["months_behind"], doc["stale"]), (6, True))
        self.assertIn("CUSR0000SEHA", doc["stale_series"])
        self.assertIn("MORTGAGE30US", doc["stale_series"])


class Run(unittest.TestCase):
    def test_a_run_reads_the_store_and_the_bureau_and_writes_four_objects(self):
        mem, out, asked = go()
        self.assertEqual((out["ok"], out["series_read"], out["series_wanted"], out["problems"]), (True, 18, 18, []))
        self.assertEqual(asked, [sid for sid, *_rest in R.SERIES.values()] + [L.WORKBOOK])
        self.assertEqual(sorted(mem.writes), sorted([L.DOCUMENT, L.RESEARCH, L.STATE, next(k for k in mem.data if k.startswith(L.ROOT + "original/"))]))
        self.assertEqual(mem.data[next(k for k in mem.data if "/original/" in k)], REAL)
        doc = mem.doc(L.DOCUMENT)
        self.assertEqual((doc["month"], doc["rents"]["research"]["quarter"], out["month"], out["research_quarter"]), ("2026-10", "2025Q3", "2026-10", "2025Q3"))
        self.assertEqual(mem.doc(L.RESEARCH)["new_tenant"][-1]["quarter"], "2025Q3")
        # the next day, same workbook: the original is not kept twice
        mem.writes.clear()
        go(mem, now=NOW + timedelta(days=1))
        self.assertEqual(sorted(mem.writes), sorted([L.DOCUMENT, L.RESEARCH, L.STATE]))
        self.assertEqual(mem.doc(L.STATE)["workbook"]["first_seen"], "2026-12-07T16:40:00Z")

    def test_a_dry_run_writes_nothing_and_hands_back_the_reading(self):
        mem, out, _ = go(dry=True)
        self.assertEqual((mem.writes, out["dry_run"], out["objects_written"], out["document"]["ok"]), ([], True, 0, True))

    def test_when_the_bureau_does_not_answer_the_figures_held_stay_and_the_reading_says_so(self):
        mem, _, _ = go()
        for failure in (OSError("timed out"), b"<html>maintenance</html>", xlsx({k: (v if k != "R-CPI-NTR" else v[:2] + v[-70:-10] + v[-1:]) for k, v in BOOK.items()})):
            mem.writes.clear()
            _, out, _ = go(mem, workbook=failure, now=NOW + timedelta(days=1))
            self.assertTrue(out["ok"])
            self.assertEqual(len(out["problems"]), 1)
            self.assertIn("research workbook was not read", out["problems"][0])
            self.assertEqual(sorted(mem.writes), sorted([L.DOCUMENT, L.STATE]))            # the research file held is not rewritten
            doc = mem.doc(L.DOCUMENT)
            self.assertEqual((doc["rents"]["research"]["quarter"], doc["problems"]), ("2025Q3", out["problems"]))

    def test_a_series_that_comes_back_short_or_shrunken_is_not_taken(self):
        mem, _, _ = go()
        table = store()
        table["ACTLISCOUUS"] = table["ACTLISCOUUS"][:40]                   # under the fewest a real answer has
        table["USAUCSFRCONDOSMSAMID"] = table["USAUCSFRCONDOSMSAMID"][-200:]            # enough, yet far fewer than held
        del table["MSACSR"]
        _, out, _ = go(mem, series=table, now=NOW + timedelta(days=1))
        self.assertEqual((out["ok"], out["series_read"]), (True, 15))
        self.assertEqual([p.split(":")[0] for p in out["problems"]], ["USAUCSFRCONDOSMSAMID", "ACTLISCOUUS", "MSACSR"])
        self.assertIn("322 were held", out["problems"][0])
        doc = mem.doc(L.DOCUMENT)
        self.assertEqual(("zillow" in doc["housing"]["values"], "active" in doc["housing"]["listings"], "price_cuts" in doc["housing"]["listings"]), (False, False, False))

    def test_without_the_rent_series_the_last_good_reading_is_left_where_it_is(self):
        mem, _, _ = go()
        good = mem.data[L.DOCUMENT]
        table = store()
        del table["CUSR0000SEHA"]
        mem.writes.clear()
        _, out, _ = go(mem, series=table, now=NOW + timedelta(days=1))
        self.assertEqual((out["ok"], "rent" in out["why"]), (False, True))
        self.assertNotIn(L.DOCUMENT, mem.writes)
        self.assertEqual(mem.data[L.DOCUMENT], good)
        self.assertEqual(mem.doc(L.STATE)["ok"], False)

    def test_the_stores_two_shapes_read_the_same(self):
        pairs = {"obs": [["2026-09-01", 1.5], ["2026-10-01", "2.5"], ["2026-11-01", "."], ["2026-08-01", 1.0]]}
        bars = {"bars": [{"time": "2026-08-01", "close": 1.0}, {"date": "2026-09-01T00:00:00Z", "value": 1.5}, {"time": "2026-10-01", "close": 2.5}, {"time": "2026-11-01", "close": None}]}
        want = [["2026-08-01", 1.0], ["2026-09-01", 1.5], ["2026-10-01", 2.5]]
        self.assertEqual((L.rows_of(pairs), L.rows_of(bars), L.rows_of({}), L.rows_of([])), (want, want, [], []))


class Transport(unittest.TestCase):
    def test_the_bureau_is_asked_as_itself_and_nothing_else_is_asked_through_that_door(self):
        seen = []

        class Reply(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opened(req, timeout=None):
            seen.append((req.full_url, dict(req.header_items())))
            return Reply(REAL)

        with patch("urllib.request.urlopen", opened):
            self.assertEqual(L.ask(L.WORKBOOK), REAL)
            for other in ("https://www.bls.gov/cpi/", "https://www.zillow.com/research/data/", "http://www.bls.gov/cpi/research-series/r-cpi-ntr-and-r-cpi-atr.xlsx"):
                with self.assertRaises(ValueError):
                    L.ask(other)
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0][1]["User-agent"], "JustHodl-research/1.0 (+https://justhodl.ai)")

    def test_a_series_is_asked_of_the_systems_own_store_under_its_fred_name(self):
        seen = []

        class Reply(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def opened(req, timeout=None):
            seen.append(req.full_url)
            if len(seen) == 1:
                raise OSError("reset")
            return Reply(json.dumps({"obs": [["2026-10-01", 451.3]]}).encode())

        with patch("urllib.request.urlopen", opened):
            self.assertEqual(L.serve("CUSR0000SEHA", sleep=lambda s: None), [["2026-10-01", 451.3]])
        self.assertEqual(seen, [L.RESOLVER + "/series?id=fred%3ACUSR0000SEHA"] * 2)

    def test_the_sources_ask_only_the_store_and_the_bureau(self):
        for name in ("lambda_function.py", "rents_housing.py", "rent_workbook.py"):
            text = (SOURCE / name).read_text(encoding="utf-8")
            self.assertNotIn("\x40", text, name)
            for host in ("zillowstatic", "redfin.com", "apartmentlist.com", "s3.amazonaws", "econdata"):
                self.assertNotIn(host, text, (name, host))
        tree = ast.parse((SOURCE / "lambda_function.py").read_text(encoding="utf-8"))
        callers = [n.name for n in tree.body if isinstance(n, ast.FunctionDef) and any(isinstance(x, ast.Attribute) and x.attr == "urlopen" for x in ast.walk(n))]
        self.assertEqual(callers, ["ask", "serve"])
        for name in ("rents_housing.py", "rent_workbook.py"):
            self.assertNotIn("urllib", (SOURCE / name).read_text(encoding="utf-8"), name)
        # the two publishers' addresses in the arithmetic are credit links, never requests
        self.assertEqual({p["link"] for k, p in R.PUBLISHERS.items() if k in ("realtor", "zillow")}, {"https://www.realtor.com/research/data/", "https://www.zillow.com/research/data/"})


if __name__ == "__main__":
    unittest.main(verbosity=1)
