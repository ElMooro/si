"""Tests for justhodl-taiwan-revenue: the reader of the exchanges' monthly revenue file, the panel, the published reading
and the bank end to end on an in-memory bucket with a made-up publisher that serves files in the shape the Market
Observation Post System served on 2026-12-07 (ops 7287). Run: python run_tests.py"""
from datetime import datetime, timezone
import gzip
import io
import json
import os
import re
import sys
import unittest
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lambda_function as L  # noqa: E402
import tw_parse as P  # noqa: E402
import tw_read as R  # noqa: E402

HEAD = "出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,營業收入-上月比較增減(%),營業收入-去年同月增減(%),累計營業收入-當月累計營收,累計營業收入-去年累計營收,累計營業收入-前期比較增減(%),備註"
P.FIRST = "2024-01"
MONTHS = P.months("2024-01", "2026-11")
# code: (market, filed name, industry, revenue in 2024-01, growth a year)
WORLD = {"2330": ("sii", "台積電", "半導體業", 200_000_000, 1.50), "2317": ("sii", "鴻海", "其他電子業", 500_000_000, 1.30), "2382": ("sii", "廣達", "電腦及週邊設備業", 100_000_000, 2.00),
         "2454": ("sii", "別家公司", "半導體業", 40_000_000, 1.10), "5274": ("otc", "信驊", "半導體業", 600_000, 1.80), "3324": ("otc", "雙鴻", "電腦及週邊設備業", 1_500_000, 1.20)}
for k in range(40):
    WORLD["%d" % (1101 + k)] = ("sii", "水泥%d" % k, "水泥工業", 2_000_000 + 10_000 * k, 0.90 if k % 4 == 0 else 1.05)
for k in range(20):
    WORLD["%d" % (4101 + k)] = ("otc", "生技%d" % k, "生技醫療業", 300_000 + 5_000 * k, 1.02)
EARLY = {"2330", "5274"} | {"%d" % (1101 + k) for k in range(8)}          # who has filed 2026-11 by 2026-12-07


def revenue(code, month):
    base, g = WORLD[code][3], WORLD[code][4]
    k = MONTHS.index(month) if month in MONTHS else (int(month[:4]) - 2024) * 12 + int(month[5:7]) - 1
    return int(base * g ** (k / 12.0))


def roc(month):
    return "%d/%d" % (int(month[:4]) - 1911, int(month[5:7]))


def csv_of(market, month, only=None, drop=()):
    lines = ["﻿" + HEAD]
    for code, (mk, name, industry, _b, _g) in sorted(WORLD.items()):
        if mk != market or code in drop or (only is not None and code not in only):
            continue
        ya = revenue(code, P.month_before(month, 12))
        lines.append('"115/12/06","%s","%s","%s","%s","%s","%d","%d","1.0","2.0","%d","%d","3.0","-"' % (
            roc(month), code, name, industry, "{:,}".format(revenue(code, month)), revenue(code, P.month_before(month)), ya, revenue(code, month) * 3, ya * 3))
    lines.append('"115/12/06","%s","合計","","","999","","","","","","","",""' % roc(month))
    return ("\n".join(lines) + "\n").encode("utf-8")


class Publisher:
    """Serves the world. filed: {month: set of codes} for a month still being filed; broken: {(market, month): exception or bytes}."""

    def __init__(self, filed=None, broken=None, drop=None):
        self.filed, self.broken, self.drop, self.asked = filed or {"2026-11": EARLY}, broken or {}, drop or {}, []

    def __call__(self, url):
        market, y, m = re.search(r"/t21/(\w+)/&fileName=t21sc03_(\d+)_(\d+)\.csv", url).groups()
        month = "%04d-%02d" % (int(y) + 1911, int(m))
        self.asked.append((market, month))
        hit = self.broken.get((market, month))
        if isinstance(hit, Exception):
            raise hit
        if hit is not None:
            return hit
        if month not in MONTHS:
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
        return csv_of(market, month, only=self.filed.get(month), drop=self.drop.get((market, month), ()))


class NoSuchKey(Exception):
    pass


class Bucket:
    def __init__(self):
        self.objects, self.puts = {}, []

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.objects:
            raise NoSuchKey(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.objects[Key] = Body
        self.puts.append(Key)

    def doc(self, key):
        raw = self.objects[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


AT = datetime(2026, 12, 7, 3, 0, tzinfo=timezone.utc)                     # 11:00 on 7 December in Taipei: November is being filed
QUIET = dict(pause=0, log=lambda *_: None)


def first_light(s3=None, pub=None, **kw):
    s3, pub = s3 or Bucket(), pub or Publisher()
    return s3, pub, L.run(s3, pub, now=AT, backfill=400, **dict(QUIET, **kw))


class Reader(unittest.TestCase):
    def test_the_republic_calendar_and_the_file_address(self):
        self.assertEqual((P.roc_month("114/10"), P.roc_month("11510"), P.roc_month("102/1"), P.roc_month("x")), ("2025-10", "2026-10", "2013-01", None))
        self.assertEqual((P.roc_day("115/12/06"), P.roc_day("1151117"), P.roc_day("")), ("2026-12-06", "2026-11-17", None))
        self.assertTrue(P.url("otc", "2013-01").endswith("filePath=/t21/otc/&fileName=t21sc03_102_1.csv"))
        self.assertEqual((P.month_before("2026-01"), P.month_before("2026-03", 14), P.months("2025-11", "2026-02")), ("2025-12", "2025-01", ["2025-11", "2025-12", "2026-01", "2026-02"]))

    def test_a_months_file_is_read_with_its_marks_and_its_total_line_left_out(self):
        rows = P.read_csv(csv_of("sii", "2026-10"), "2026-10")
        self.assertEqual(len(rows), 44)
        tsmc = next(r for r in rows if r["code"] == "2330")
        self.assertEqual((tsmc["name"], tsmc["industry"], tsmc["revenue"], tsmc["year_ago"], tsmc["table_date"]), ("台積電", "半導體業", revenue("2330", "2026-10"), revenue("2330", "2025-10"), "2026-12-06"))
        self.assertEqual(tsmc["ytd"], tsmc["revenue"] * 3)
        self.assertEqual(P.month_rows("sii", [tsmc])["2330"][:3], ["sii", tsmc["revenue"], tsmc["year_ago"]])

    def test_an_answer_that_is_no_table_is_nothing_filed_and_a_wrong_table_is_refused(self):
        self.assertEqual(P.read_csv(b"<html><body>no data</body></html>", "2026-11"), [])
        self.assertEqual(P.read_csv(b"", "2026-11"), [])
        with self.assertRaisesRegex(ValueError, "another month"):
            P.read_csv(csv_of("sii", "2026-09"), "2026-10")
        with self.assertRaisesRegex(ValueError, "no longer has the fields"):
            P.read_csv(csv_of("sii", "2026-10").replace("營業收入-當月營收".encode(), "營收".encode()), "2026-10")
        with self.assertRaisesRegex(ValueError, "without the company-code column"):
            P.read_csv(b"a,b,c,d,e,f,g,h,i,j\n1,2,3,4,5,6,7,8,9,10\n", "2026-10")

    def test_the_panel_replaces_whole_months_and_keeps_the_rest(self):
        p = P.panel_merge(P.new_panel(), {"2026-01": {"A": 1, "B": 2}, "2026-03": {"A": 3}})
        self.assertEqual((p["months"], p["revenue"]), (["2026-01", "2026-03"], {"A": [1, 3], "B": [2, None]}))
        p = P.panel_merge(p, {"2026-02": {"B": 5, "C": 7}, "2026-01": {"A": 9}})
        self.assertEqual((p["months"], p["revenue"]), (["2026-01", "2026-02", "2026-03"], {"A": [9, None, 3], "B": [None, 5, None], "C": [None, 7, None]}))

    def test_which_month_is_whole_and_which_is_being_filed(self):
        counts = {"2026-08": 66, "2026-09": 66, "2026-10": 66, "2026-11": 10}
        self.assertEqual(R.which_months(counts, "2026-12-07"), ("2026-10", "2026-11"))
        self.assertEqual(R.which_months(counts, "2026-12-11"), ("2026-11", None))
        self.assertEqual(R.which_months(dict(counts, **{"2026-11": 65}), "2026-12-07"), ("2026-11", None))
        self.assertEqual(R.which_months({}, "2026-12-07"), (None, None))


class Bank(unittest.TestCase):
    def test_the_first_run_fetches_every_month_and_publishes_the_reading(self):
        s3, pub, out = first_light()
        self.assertEqual((out["ok"], out["errors"], out["months_still_to_fetch"], out["stopped"]), (True, [], 0, None))
        self.assertEqual((out["requests"], out["months_changed_count"], out["months_held"], out["companies"]), (70, 35, 35, 66))
        self.assertEqual((out["month"], out["in_progress"], out["filed_so_far"], out["document_changed"]), ("2026-10", "2026-11", 10, True))
        for key in s3.puts:
            self.assertTrue(key.startswith("data/warm/taiwan-revenue/") or key == "data/taiwan-revenue.json", key)
        panel = s3.doc("data/warm/taiwan-revenue/panel.json.gz")
        self.assertEqual((panel["months"][0], panel["months"][-1], len(panel["months"])), ("2024-01", "2026-11", 35))
        self.assertEqual(panel["revenue"]["2330"][-2:], [revenue("2330", "2026-10"), revenue("2330", "2026-11")])
        self.assertIsNone(panel["revenue"]["2317"][-1])
        self.assertEqual(s3.doc("data/warm/taiwan-revenue/companies.json.gz")["5274"], {"first": "2024-01", "name": "信驊", "industry": "半導體業", "market": "otc", "last": "2026-11"})
        month = s3.doc("data/warm/taiwan-revenue/month/2026-10.json.gz")
        self.assertEqual((len(month["rows"]), month["rows"]["5274"][0], month["columns"]), (66, "otc", P.ROW))
        self.assertEqual(gzip.decompress(s3.objects["data/warm/taiwan-revenue/original/otc/2026-10.csv.gz"]), csv_of("otc", "2026-10"))
        doc = s3.doc("data/taiwan-revenue.json")
        self.assertEqual((doc["schema"], doc["ok"], doc["month"], doc["history_from"], doc["companies_held"]), ("taiwan-revenue.v1", True, "2026-10", "2024-01", 66))
        self.assertIn("Open Government Data License", doc["source"]["licence"])
        chain = {c["code"]: c for c in doc["chain"]["companies"]}
        self.assertEqual(sorted(chain), ["2317", "2330", "2382", "3324", "5274"])
        self.assertEqual(doc["checks"]["name_differs"], [{"code": "2454", "expected": "聯發科", "filed": "別家公司"}])
        self.assertEqual((chain["2330"]["month"], chain["2330"]["name"], chain["2330"]["us_listed"], chain["2330"]["role"], chain["2330"]["record"]), ("2026-11", "TSMC", "TSM", "Foundry", True))
        self.assertAlmostEqual(chain["2330"]["yoy"], 50.0, delta=0.05)
        self.assertAlmostEqual(chain["2382"]["yoy"], 100.0, delta=0.05)
        self.assertEqual((chain["2382"]["month"], len(chain["2382"]["series"]), chain["2382"]["series_from"]), ("2026-10", 34, "2024-01"))
        self.assertAlmostEqual(chain["2330"]["yoy_3m"], 50.0, delta=0.05)
        self.assertAlmostEqual(chain["2330"]["quickening"], 0.0, delta=0.05)
        groups = {g["role"]: g for g in doc["chain"]["groups"]}
        self.assertEqual(doc["chain"]["roles"], ["Foundry", "Chip design", "Server makers", "Power and cooling"])
        self.assertEqual((groups["Server makers"]["companies"], groups["Server makers"]["growing_pct"]), (2, 100.0))
        self.assertEqual((doc["chain"]["pulse"]["companies"], doc["chain"]["pulse"]["growing"]), (5, 5))
        self.assertAlmostEqual(doc["chain"]["pulse"]["median_yoy"], 50.0, delta=0.05)
        early = doc["in_progress"]
        self.assertEqual((early["month"], early["filed"], early["expected"], early["chain_filed"], [c["code"] for c in early["chain"]]), ("2026-11", 10, 66, 2, ["2330", "5274"]))
        self.assertEqual((early["chain"][0]["first_seen"], early["chain"][0]["seen_on_or_before"], chain["2382"]["seen_on_or_before"]), ("2026-12-07", True, True))
        self.assertEqual((doc["market"]["months"][-1], doc["market"]["companies"][-1], len(doc["market"]["months"])), ("2026-10", 66, 22))
        hist = doc["history"]
        self.assertEqual((hist["from"], hist["months"][-1], len(hist["months"])), ("2025-01", "2026-10", 22))
        self.assertEqual(sorted(hist["groups"]), ["chain", "computers", "market", "semiconductors"])
        for key, g in hist["groups"].items():
            self.assertEqual({len(v) for v in g.values()}, {22}, key)
            self.assertEqual(g["yoy_3m"][:2], [None, None], key)
        self.assertEqual(hist["groups"]["market"]["revenue"][-1], doc["market"]["revenue"][-1])
        self.assertEqual(hist["groups"]["market"]["yoy"][-1], doc["market"]["yoy"][-1])
        self.assertAlmostEqual(hist["groups"]["semiconductors"]["yoy"][-1], [g for g in doc["industries"] if g["industry_zh"] == "半導體業"][0]["yoy"], delta=0.001)
        self.assertAlmostEqual(hist["groups"]["chain"]["yoy_3m"][-1], doc["chain"]["all"]["yoy_3m"], delta=0.001)
        self.assertEqual(hist["groups"]["computers"]["companies"][-1], [g for g in doc["industries"] if g["industry_zh"] == "電腦及週邊設備業"][0]["companies"])
        inds = {g["industry_zh"]: g for g in doc["industries"]}
        self.assertEqual((inds["水泥工業"]["industry"], inds["水泥工業"]["companies"], inds["水泥工業"]["growing_pct"]), ("Cement", 40, 75.0))
        self.assertEqual(doc["industries"][0]["industry"], "Other electronics")
        self.assertEqual((doc["movers"]["up"][0]["code"], doc["movers"]["up"][0]["industry"], doc["movers"]["down"][0]["industry"]), ("2382", "Computers and peripherals", "Cement"))

    def test_a_second_run_with_nothing_new_writes_only_its_own_state(self):
        s3, pub, _ = first_light()
        before, pub.asked = list(s3.puts), []
        out = L.run(s3, pub, now=AT, **QUIET)
        self.assertEqual((out["requests"], out["months_changed_count"], out["document_changed"], out["objects_written"]), (4, 0, False, 1))
        self.assertEqual(pub.asked, [("sii", "2026-11"), ("otc", "2026-11"), ("sii", "2026-10"), ("otc", "2026-10")])
        self.assertEqual(s3.puts[len(before):], ["data/warm/taiwan-revenue/_state.json.gz"])

    def test_a_company_filing_later_in_the_window_changes_the_month_and_the_reading(self):
        s3, pub, _ = first_light()
        pub.filed = {"2026-11": EARLY | {"2382"}}
        out = L.run(s3, pub, now=datetime(2026, 12, 8, 10, 30, tzinfo=timezone.utc), **QUIET)
        self.assertEqual((out["months_changed"], out["filed_so_far"], out["document_changed"]), (["2026-11"], 11, True))
        doc = s3.doc("data/taiwan-revenue.json")
        self.assertEqual([c["code"] for c in doc["in_progress"]["chain"]], ["2382", "2330", "5274"])       # largest first
        self.assertEqual([(c["first_seen"], c["seen_on_or_before"]) for c in doc["in_progress"]["chain"]], [("2026-12-08", False), ("2026-12-07", True), ("2026-12-07", True)])
        self.assertEqual(s3.doc("data/warm/taiwan-revenue/month/2026-11.json.gz")["rows"]["5274"][0], "otc")
        whole = Publisher(filed={})
        out = L.run(s3, whole, now=datetime(2026, 12, 11, 10, 30, tzinfo=timezone.utc), **QUIET)
        self.assertEqual((out["month"], out["in_progress"]), ("2026-11", None))

    def test_a_dry_run_writes_nothing(self):
        s3, pub, out = first_light(dry=True)
        self.assertEqual((s3.puts, out["objects_written"], out["months_changed_count"], out["month"]), ([], 0, 35, "2026-10"))
        self.assertTrue(out["_document"]["ok"])

    def test_a_shrunken_month_is_refused_and_one_markets_trouble_does_not_cost_the_other(self):
        s3, pub, _ = first_light()
        pub.drop = {("sii", "2026-10"): {"%d" % (1101 + k) for k in range(10)}}
        pub.broken = {("otc", "2026-11"): urllib.error.HTTPError("u", 500, "Server Error", {}, None)}
        pub.filed = {"2026-11": EARLY | {"2317"}}
        out = L.run(s3, pub, now=AT, **QUIET)
        self.assertFalse(out["ok"])
        self.assertEqual(len(out["errors"]), 2)
        self.assertRegex(" | ".join(out["errors"]), r"2026-11 otc: HTTPError.*2026-10 sii: 34 companies where 44 are held: refused")
        self.assertEqual(len(s3.doc("data/warm/taiwan-revenue/month/2026-10.json.gz")["rows"]), 66)
        nov = s3.doc("data/warm/taiwan-revenue/month/2026-11.json.gz")["rows"]
        self.assertEqual((sorted(c for c, v in nov.items() if v[0] == "otc"), "2317" in nov), (["5274"], True))

    def test_a_month_not_published_yet_is_not_an_error_and_an_old_gap_is_asked_again(self):
        s3 = Bucket()
        pub = Publisher(broken={("sii", "2026-11"): urllib.error.HTTPError("u", 404, "Not Found", {}, None), ("otc", "2026-11"): b"<html>none</html>",
                                ("sii", "2025-03"): TimeoutError("slow"), ("otc", "2025-06"): b"<html>too many requests</html>"})
        out = L.run(s3, pub, now=AT, backfill=400, **QUIET)
        self.assertEqual(out["errors"], ["2025-06 otc: an old month answered without a table (asked again next run)", "2025-03 sii: TimeoutError: slow"])
        self.assertEqual((out["months_still_to_fetch"], out["in_progress"], out["month"]), (2, None, "2026-10"))
        pub.broken, pub.asked = {}, []
        out = L.run(s3, pub, now=AT, **QUIET)
        self.assertIn(("sii", "2025-03"), pub.asked)
        self.assertIn(("otc", "2025-06"), pub.asked)
        self.assertEqual((out["ok"], out["months_still_to_fetch"], out["in_progress"]), (True, 0, "2026-11"))

    def test_a_publisher_turning_requests_away_is_left_alone_until_the_next_run(self):
        s3 = Bucket()
        gone = {(mk, m): b"<html>too many requests</html>" for m in P.months("2024-01", "2025-06") for mk in P.MARKETS}
        pub = Publisher(broken=gone)
        out = L.run(s3, pub, now=AT, backfill=400, **QUIET)
        self.assertRegex(out["stopped"], r"turning requests away: \d+ months left")
        self.assertEqual((len(out["errors"]) >= 4, out["month"], len(pub.asked)), (True, "2026-10", 2 * 17 + 4))        # 17 months answered, then four refusals in a row
        pub.broken = {}
        out = L.run(s3, pub, now=AT, backfill=400, **QUIET)
        self.assertEqual((out["months_still_to_fetch"], out["stopped"], out["errors"]), (0, None, []))

    def test_the_first_run_stops_asking_when_its_time_is_up_and_the_next_carries_on(self):
        s3, pub = Bucket(), Publisher()
        ticks = iter(range(0, 100000, 100))
        out = L.run(s3, pub, now=AT, backfill=400, budget=450, clock=lambda: next(ticks), **QUIET)
        self.assertRegex(out["stopped"], r"out of time with \d+ months still to ask")
        self.assertGreater(out["months_still_to_fetch"], 20)
        self.assertEqual(out["month"], "2026-10")
        out = L.run(s3, pub, now=AT, backfill=400, **QUIET)
        self.assertEqual((out["months_still_to_fetch"], out["stopped"], out["months_held"]), (0, None, 35))


if __name__ == "__main__":
    unittest.main(verbosity=1)
