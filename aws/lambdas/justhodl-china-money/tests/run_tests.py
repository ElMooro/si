"""Tests for justhodl-china-money: the reader of the People's Bank's three monthly tables, the panel, the reading, and
the bank end to end on an in-memory bucket with a made-up publisher that serves pages in the shape the bank's site
served on 2026-12-07 (ops 7309). The table fixtures are the bank's own tables of 2016, 2019, 2025 and 2026 reduced to
rows and cells (one row a line, cells apart by tabs). Run: python run_tests.py"""
from datetime import date, datetime, timezone
import gzip
import io
import json
import os
import sys
import unittest
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import china_money as M  # noqa: E402
import lambda_function as L  # noqa: E402
import pboc_tables as P  # noqa: E402

FIX = os.path.join(HERE, "fixtures")
BASE = "https://www.pbc.gov.cn/diaochatongjisi/116219/116319/"
YEARS = (2026, 2025, 2019, 2016)
NOW = datetime(2026, 12, 7, 11, 10, tzinfo=timezone.utc)


def read(name):
    with open(os.path.join(FIX, name), encoding="utf-8") as fh:
        return fh.read()


def table(name):
    """The reduced table as the page it was: a row a line, a cell a tab."""
    rows = "".join("<tr>%s</tr>\n" % "".join("<td class=x>%s</td>" % c for c in line.split("\t")) for line in read(name).split("\n"))
    return "<html><body><table border=1>\n%s</table></body></html>" % rows


def links(name):
    return "<html><body>%s</body></html>" % "\n".join('<div><a href="%s" target=_blank>%s</a></div>' % tuple(line.split("\t")) for line in read(name).split("\n") if line)


def section(pairs):
    return "<html><body><table>%s</table></body></html>" % "".join(
        '<tr><td align="middle" width="470">%s <a href="%s" target="_blank">htm</a> <a href="%s">xls</a> <a href="%s" target="_blank">pdf</a></td></tr>' % (
            label, url, url.replace(".htm", ".xlsx"), url.replace(".htm", ".pdf")) for label, url in pairs)


class Publisher:
    """The bank's site in memory: the statistics root, a page a year, two sections a year, three tables a year."""

    def __init__(self, years=YEARS, drop=()):
        self.pages, self.asked, self.fail = {}, [], {}
        root = "\n".join('<a href="%s%d/index.html">%d年统计数据</a>' % (BASE, y, y) for y in years)
        self.pages[P.ROOT_PAGE] = "<html><body>%s<a href='/en/3688006/index.html'>English Version</a></body></html>" % root
        for y in years:
            self.pages["%s%d/index.html" % (BASE, y)] = (
                '<a href="%s%d/afre/index.html">社会融资规模</a><a href="%s%d/money/index.html">货币统计概览</a><a href="%s%d/funds/index.html">金融机构信贷收支统计</a>'
                '<a href="%s%d/afre/index.html">社会融资规模 Aggregate Financing to the Real Economy</a>' % (BASE, y, BASE, y, BASE, y, BASE, y))
            t = "https://www.pbc.gov.cn/diaochatongjisi/attachDir/%d/%s.htm"
            self.pages["%s%d/money/index.html" % (BASE, y)] = section([("官方储备资产 Official reserve assets", t % (y, "reserves")), ("货币供应量 Money Supply", t % (y, "money"))])
            self.pages["%s%d/afre/index.html" % (BASE, y)] = section(
                [("地区社会融资规模增量统计表 Aggregate Financing to the Real Economy（flow）by Province", t % (y, "province")),
                 ("社会融资规模增量统计表 Aggregate Financing to the Real Economy (Flow)", t % (y, "afre_flow")),
                 ("社会融资规模存量统计表 Aggregate Financing to the Real Economy (Stock)", t % (y, "afre_stock"))])
            for key in ("money", "afre_flow", "afre_stock"):
                if (y, key) not in drop:
                    self.pages[t % (y, key)] = table("%d.%s.tsv" % (y, key))

    def __call__(self, url):
        self.asked.append(url)
        if url in self.fail:
            raise self.fail[url]
        if url not in self.pages:
            raise urllib.error.HTTPError(url, 404, "Not Found", {}, io.BytesIO(b""))
        return self.pages[url].encode("utf-8")


class NoSuchKey(Exception):
    response = {"Error": {"Code": "NoSuchKey"}}


class Bucket:
    def __init__(self):
        self.data, self.puts = {}, []

    def get_object(self, Bucket, Key):  # noqa: N803
        if Key not in self.data:
            raise NoSuchKey()
        return {"Body": io.BytesIO(self.data[Key])}

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.data[Key] = Body
        self.puts.append(Key)

    def doc(self, key):
        raw = self.data[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def run(bucket, publisher, now=NOW, **kw):
    return L.run(bucket, publisher, now=now, pause=0, log=lambda *_: None, **kw)


class Tables(unittest.TestCase):
    def test_money_supply_of_2026_reads_the_three_aggregates_month_by_month(self):
        t = P.parse_money(table("2026.money.tsv"))
        self.assertEqual(t["months"], ["2026-%02d" % m for m in range(1, 13)])
        self.assertEqual(sorted(t["series"]["m2"]), ["2026-%02d" % m for m in range(1, 11)], "November and December are not published: absent, not zero")
        self.assertEqual(t["series"]["m2"]["2026-01"], 3471860.39)
        self.assertEqual(t["series"]["m1"]["2026-02"], 1159258.82)
        self.assertEqual(t["series"]["m0"]["2026-01"], 146138.60)
        self.assertEqual(len(t["series"]["m1"]), 10)
        self.assertEqual(len(t["series"]["m0"]), 10)
        self.assertEqual(t["comparable"], {})

    def test_the_2025_table_carries_the_banks_own_comparable_narrow_money_for_2024(self):
        t = P.parse_money(table("2025.money.tsv"))
        self.assertEqual(len(t["series"]["m2"]), 12)
        self.assertEqual(t["series"]["m1"]["2025-01"], 1124457.45)
        self.assertEqual(t["comparable"]["m1"]["2024-01"], 1120120.0)
        self.assertEqual(len(t["comparable"]["m1"]), 12)
        self.assertEqual(t["comparable_growth"]["m1"]["2024-01"], 3.3)
        self.assertEqual(t["comparable_growth"]["m1"]["2024-05"], -0.8)
        self.assertNotIn("2024-01", t["series"]["m1"], "a restated month of an earlier year is never put among the published ones")

    def test_older_tables_read_the_same_and_a_restated_growth_is_kept_beside(self):
        t = P.parse_money(table("2019.money.tsv"))
        self.assertEqual(t["series"]["m2"]["2019-12"], 1986488.82)
        self.assertEqual(t["comparable_growth"]["m2"]["2017-01"], 10.7)
        self.assertEqual(t["comparable"], {})
        t = P.parse_money(table("2016.money.tsv"))
        self.assertEqual(t["series"]["m2"]["2016-12"], 1550066.67)
        self.assertEqual(t["series"]["m0"]["2016-12"], 68303.87)

    def test_financing_flow_reads_the_first_block_only_with_its_own_columns(self):
        t = P.parse_flow(table("2026.afre_flow.tsv"))
        self.assertEqual(t["columns"], ["total", "rmb_loans", "fx_loans", "entrusted_loans", "trust_loans", "bankers_acceptances", "corporate_bonds", "government_bonds",
                                        "equity", "asset_backed", "written_off"])
        self.assertEqual(sorted(t["rows"]), ["2026-%02d" % m for m in range(1, 11)])
        self.assertEqual(t["rows"]["2026-01"], {"total": 72185.0, "rmb_loans": 49016.0, "fx_loans": 468.0, "entrusted_loans": -192.0, "trust_loans": -4.0,
                                                "bankers_acceptances": 6293.0, "corporate_bonds": 5033.0, "government_bonds": 9764.0, "equity": 291.0,
                                                "asset_backed": -99.0, "written_off": 355.0})
        t = P.parse_flow(table("2019.afre_flow.tsv"))
        self.assertEqual(len(t["rows"]), 12, "the 2019 table has later blocks with other meanings (shares, restated months): not read")
        self.assertEqual(t["rows"]["2019-12"]["total"], 22013.0)
        self.assertEqual(t["rows"]["2019-11"]["rmb_loans"], 13633.0)
        t = P.parse_flow(table("2016.afre_flow.tsv"))
        self.assertEqual(t["columns"], ["total", "rmb_loans", "fx_loans", "entrusted_loans", "trust_loans", "bankers_acceptances", "corporate_bonds", "equity"])
        self.assertEqual(t["rows"]["2016-01"]["equity"], 1469.0)
        self.assertNotIn("government_bonds", t["rows"]["2016-01"], "a component the bank did not count then is absent, not zero")

    def test_financing_stock_reads_balance_and_the_banks_own_growth(self):
        t = P.parse_stock(table("2026.afre_stock.tsv"))
        self.assertEqual(t["months"], ["2026-%02d" % m for m in range(1, 13)])
        self.assertEqual(t["rows"]["total"]["2026-01"], {"stock": 449.11, "growth": 8.2})
        self.assertEqual(t["rows"]["total"]["2026-10"], {"stock": 469.16, "growth": 7.2})
        self.assertEqual(sorted(t["rows"]["total"]), ["2026-%02d" % m for m in range(1, 11)])
        self.assertEqual(t["rows"]["government_bonds"]["2026-03"], {"stock": 98.47, "growth": 15.9})
        self.assertEqual(len(t["rows"]), 11)
        t = P.parse_stock(table("2019.afre_stock.tsv"))
        self.assertEqual(t["rows"]["total"]["2019-01"], {"stock": 231.55, "growth": 10.9})
        self.assertEqual(len(t["rows"]["total"]), 12)
        self.assertEqual(t["rows"]["written_off"]["2019-01"]["stock"], 3.04)
        t = P.parse_stock(table("2016.afre_stock.tsv"))
        self.assertEqual(t["rows"]["rmb_loans"]["2016-01"], {"stock": 95.29, "growth": 14.9}, "'其中:' before a name is taken off")
        self.assertEqual(t["rows"]["total"]["2016-12"], {"stock": 156.0, "growth": 12.8})

    def test_a_page_that_is_not_the_table_gives_nothing(self):
        for parse in (P.parse_money, P.parse_flow, P.parse_stock):
            for page in ("", "<html><body>Attention Required</body></html>", "<table><tr><td>项目 Item</td><td>2026.01</td></tr></table>", table("2026.year.links.tsv")):
                with self.assertRaises(P.Shape):
                    parse(page)
        with self.assertRaises(P.Shape):
            P.parse_money(table("2026.afre_flow.tsv"))
        with self.assertRaises(P.Shape):
            P.parse_flow(table("2026.money.tsv"))
        with self.assertRaises(P.Shape):
            P.parse_stock(table("2026.money.tsv"))

    def test_figures_and_months_are_read_strictly(self):
        self.assertEqual([P.number(x) for x in ("1,234.5", "-192", "3.3%", " 8.2 ", "", "—", "n/a", "1e3", "NaN", None, 5)], [1234.5, -192.0, 3.3, 8.2, None, None, None, None, None, None, None])
        self.assertEqual([P.month(x) for x in ("2026.01", "2026.1", "2019.12", "2026.13", "2026", "项目 Item", "2026.00", None)], ["2026-01", "2026-01", "2019-12", None, None, None, None, None])

    def test_the_real_index_pages_lead_to_the_three_tables(self):
        years = P.year_pages(links("root.links.tsv"))
        self.assertEqual((min(years), max(years)), (1999, 2026))
        self.assertTrue(years[2026].endswith("/116319/2026ntjsj/index.html"))
        self.assertTrue(years[2025].endswith("/116319/5570903/index.html"))
        sections = P.section_pages(links("2026.year.links.tsv"), years[2026])
        self.assertEqual(sorted(sections), ["afre", "money"])
        self.assertTrue(sections["money"].endswith("/2026ntjsj/hbtjgl/index.html"))
        self.assertTrue(sections["afre"].endswith("/2026ntjsj/shrzgm/index.html"))
        money = [tuple(line.split("\t")) for line in read("2026.money.section.tsv").split("\n") if line]
        afre = [tuple(line.split("\t")) for line in read("2026.afre.section.tsv").split("\n") if line]
        files = P.table_files(section(money), sections["money"])
        self.assertEqual(len(files), 7)
        self.assertEqual(P.pick(files, "money"), "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317321971322.htm")
        files = P.table_files(section(afre), sections["afre"])
        self.assertEqual(P.pick(files, "afre_flow"), "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317235249469.htm")
        self.assertEqual(P.pick(files, "afre_stock"), "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/11/2026111317240340459.htm")

    def test_only_the_banks_own_host_is_followed_and_the_province_table_is_not_taken(self):
        page = ('<a href="https://elsewhere.example/2026/index.html">2026年统计数据</a><a href="http://www.pbc.gov.cn/x/2025/index.html">2025年统计数据</a>'
                '<a href="/diaochatongjisi/116219/116319/2024x/index.html">2024年统计数据</a>')
        self.assertEqual(P.year_pages(page), {2024: BASE + "2024x/index.html"}, "another host, or plain http, is not followed")
        files = P.table_files(section([("地区社会融资规模增量统计表 by Province", "https://www.pbc.gov.cn/a/province.htm"),
                                       ("社会融资规模增量统计表 (Flow)", "https://evil.example/flow.htm")]), BASE)
        self.assertIsNone(P.pick(files, "afre_flow"))
        with self.assertRaises(P.Shape):
            P.year_pages("<html><body>Attention Required</body></html>")
        with self.assertRaises(ValueError):
            L.ask("https://camlmac.pbc.gov.cn/diaochatongjisi/x.htm")


def panel_of(*years):
    panel = M.new_panel()
    for y in years:
        for key in ("money", "afre_flow", "afre_stock"):
            M.merge_year(panel, y, key, P.PARSERS[key](table("%d.%s.tsv" % (y, key))))
    return panel


class Arithmetic(unittest.TestCase):
    def test_money_growth_is_worked_from_the_balances_and_from_the_banks_comparable_base(self):
        panel = panel_of(2025, 2026)
        self.assertAlmostEqual(M.money_yoy(panel, "m2", "2026-01"), (3471860.39 / 3185247.18 - 1) * 100, places=9)
        self.assertEqual(round(M.money_yoy(panel, "m2", "2026-01"), 1), 9.0)
        self.assertAlmostEqual(M.money_yoy(panel, "m1", "2026-01"), (1179680.52 / 1124457.45 - 1) * 100, places=9)
        self.assertAlmostEqual(M.money_yoy(panel, "m1", "2025-01"), (1124457.45 / 1120120.0 - 1) * 100, places=9, msg="2025 narrow money against the comparable 2024 balance")
        self.assertEqual(round(M.money_yoy(panel, "m1", "2025-01"), 1), 0.4)
        self.assertEqual(M.money_yoy(panel, "m1", "2024-01"), 3.3, "the bank's restated growth is used as it stands")
        self.assertIsNone(M.money_yoy(panel, "m2", "2025-01"), "no base month, no growth")
        self.assertIsNone(M.money_yoy(panel, "m2", "2026-11"))

    def test_twelve_month_flow_needs_every_month(self):
        panel = panel_of(2025, 2026)
        want = sum(panel["flow"]["total"]["2025-%02d" % m] for m in (11, 12)) + sum(panel["flow"]["total"]["2026-%02d" % m] for m in range(1, 11))
        self.assertEqual(M.flow_sum(panel, "total", "2026-10"), want)
        self.assertIsNone(M.flow_sum(panel, "total", "2025-10"), "a month before the panel begins: no sum, not a short one")
        del panel["flow"]["total"]["2026-03"]
        self.assertIsNone(M.flow_sum(panel, "total", "2026-10"))

    def test_the_impulse_is_the_change_in_new_financing_against_the_stock_a_year_earlier(self):
        panel = M.new_panel()
        months = [M.month_add("2022-01", i) for i in range(48)]
        panel["stock"]["total"] = {m: 100.0 + 2.0 * i for i, m in enumerate(months)}
        panel["flow"]["total"] = {m: (10000.0 if m < "2025-01" else 20000.0) for m in months}       # one, then two trillion a month
        first = M.impulse(panel, "2025-12")
        a = 12 * 20000.0 / M.TRN / panel["stock"]["total"]["2024-12"] * 100
        b = 12 * 10000.0 / M.TRN / panel["stock"]["total"]["2023-12"] * 100
        self.assertAlmostEqual(first, a - b, places=9)
        self.assertIsNone(M.impulse(panel, "2023-06"), "two years of flow and a stock two years back are needed")
        self.assertEqual(M.word({m: 5.0 for m in months}, "2025-12"), "steady")
        self.assertEqual(M.word({m: 5.0 + 0.2 * i for i, m in enumerate(months)}, "2025-12"), "quickening")
        self.assertEqual(M.word({m: 9.0 - 0.2 * i for i, m in enumerate(months)}, "2025-12"), "slowing")
        self.assertIsNone(M.word({"2025-12": 5.0}, "2025-12"))

    def test_a_years_table_replaces_that_year_only_and_counts_what_changed(self):
        panel = panel_of(2025, 2026)
        again = P.parse_money(table("2026.money.tsv"))
        self.assertEqual(M.merge_year(panel, 2026, "money", again), 0, "the same table changes nothing")
        again["series"]["m2"]["2026-10"] += 1.0                                # a revision
        again["series"]["m2"]["2026-11"] = 3600000.0                           # a new month
        self.assertEqual(M.merge_year(panel, 2026, "money", again), 3)
        self.assertEqual(panel["money"]["m2"]["2026-11"], 3600000.0)
        self.assertEqual(panel["money"]["m2"]["2025-12"], 3402948.06, "another year is untouched")
        self.assertEqual(panel["money_comparable"]["m1"]["2024-01"], 1120120.0)

    def test_the_reading_from_the_real_tables(self):
        panel = panel_of(2016, 2019, 2025, 2026)
        doc = M.build(panel, date(2026, 12, 7), "2026-12-07T11:10:00Z", names=P.ENGLISH)
        self.assertTrue(doc["ok"])
        self.assertEqual((doc["month"], doc["months_behind"], doc["stale"]), ("2026-10", 2, False))
        self.assertEqual(doc["money"]["m2"]["level_trn"], round(panel["money"]["m2"]["2026-10"] / 10000, 2))
        self.assertEqual(doc["money"]["m2"]["yoy_pct"], round((panel["money"]["m2"]["2026-10"] / panel["money"]["m2"]["2025-10"] - 1) * 100, 2))
        self.assertEqual(doc["financing"]["stock_trn"], 469.16)
        self.assertEqual(doc["financing"]["stock_yoy_pct"], 7.2)
        self.assertEqual(doc["financing"]["flow_month_trn"], 1.14)
        self.assertEqual(doc["financing"]["flow_year_to_date_trn"], round(sum(panel["flow"]["total"]["2026-%02d" % m] for m in range(1, 11)) / 10000, 2))
        self.assertIsNotNone(doc["financing"]["flow_12m_trn"])
        self.assertIsNone(doc["credit_impulse"]["pp"], "with 2024 missing in this test the impulse has no base: absent, not guessed")
        self.assertEqual(doc["credit_impulse"]["stock_growth_change_12m_pp"], round(7.2 - panel["stock_growth"]["total"]["2025-10"], 1))
        self.assertEqual(doc["components"][0]["key"], "rmb_loans")
        self.assertEqual(doc["components"][0]["name"], "RMB loans")
        self.assertEqual(len(doc["components"]), 10)
        self.assertEqual(doc["history"]["months"][-1], "2026-10")
        self.assertEqual(len(doc["history"]["m2_yoy"]), len(doc["history"]["months"]))
        self.assertIn("China, 2026-10: broad money", doc["headline"])
        self.assertNotIn("STALE", doc["headline"])
        json.dumps(doc, allow_nan=False)
        late = M.build(panel, date(2027, 3, 1), "2027-03-01T11:10:00Z")
        self.assertTrue(late["stale"])
        self.assertIn("STALE: the newest month is 5 months old.", late["headline"])
        empty = M.build(M.new_panel(), date(2026, 12, 7), "x")
        self.assertFalse(empty["ok"])
        self.assertNotIn("money", empty)


class Bank(unittest.TestCase):
    def test_first_run_fills_every_listed_year_and_keeps_the_originals_outside_the_published_folder(self):
        b, pub = Bucket(), Publisher()
        out = run(b, pub)
        self.assertTrue(out["ok"], out["problems"])
        self.assertEqual(out["requests"], 1 + 4 * 6)
        self.assertEqual((out["month"], out["months_behind"], out["stale"]), ("2026-10", 2, False))
        originals = [k for k in b.data if k.startswith("china-money-bank/original/")]
        self.assertEqual(len(originals), 12)
        self.assertTrue(all(k.endswith(".htm.gz") and not k.startswith("data/") for k in originals), "a closed prefix, and no name the bucket publishes")
        self.assertEqual(sorted(k for k in b.data if k.startswith("data/")), ["data/china-money.json", "data/warm/china-money/_state.json.gz", "data/warm/china-money/panel.json.gz"])
        doc = b.doc("data/china-money.json")
        self.assertEqual(doc["schema"], "china-money.v1")
        self.assertEqual(doc["financing"]["stock_yoy_pct"], 7.2)
        self.assertEqual(doc["tables"]["money"]["newest"], "2026-10")
        self.assertIsNone(doc["seen_on_or_before"], "months of the first fill are history: no day is claimed for them")
        state = b.doc("data/warm/china-money/_state.json.gz")
        self.assertEqual({y: v.get("complete") for y, v in state["years"].items()}, {"2026": False, "2025": True, "2019": True, "2016": True})
        self.assertTrue(all(u.startswith("https://www.pbc.gov.cn/") for u in pub.asked))

    def test_a_daily_run_asks_this_year_only_and_notes_the_day_a_new_month_appears(self):
        b, pub = Bucket(), Publisher()
        run(b, pub)
        pub.asked.clear()
        puts = len(b.puts)
        out = run(b, pub, now=datetime(2026, 12, 8, 11, 10, tzinfo=timezone.utc))
        self.assertEqual(out["requests"], 1 + 6)
        self.assertEqual(out["figures_changed"], {})
        self.assertEqual(b.puts[puts:], ["data/china-money.json", "data/warm/china-money/_state.json.gz"], "nothing changed: no table, no panel written again")
        t = "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/%s.htm"
        rows = read("2026.money.tsv").split("\n")
        rows[5] = "\t".join(rows[5].split("\t")[:11] + ["3600000.00", "", ""])
        rows[7] = "\t".join(rows[7].split("\t")[:12] + ["1250000.00", "", ""])
        pub.pages[t % "money"] = "<table>%s</table>" % "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % c for c in r.split("\t")) for r in rows)
        stock = read("2026.afre_stock.tsv").split("\n")
        cells = stock[7].split("\t")
        cells[21:23] = ["471.00", "7.3"]
        stock[7] = "\t".join(cells)
        pub.pages[t % "afre_stock"] = "<table>%s</table>" % "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % c for c in r.split("\t")) for r in stock)
        out = run(b, pub, now=datetime(2026, 12, 12, 11, 10, tzinfo=timezone.utc))
        self.assertEqual(out["month"], "2026-11")
        doc = b.doc("data/china-money.json")
        self.assertEqual(doc["seen_on_or_before"], "2026-12-12")
        self.assertEqual(doc["financing"]["stock_yoy_pct"], 7.3)
        self.assertEqual(doc["money"]["m2"]["level_trn"], 360.0)
        self.assertEqual(len([k for k in b.data if k.startswith("china-money-bank/original/2026/")]), 5, "the two changed tables are kept beside the first three")

    def test_january_asks_last_year_again_while_it_is_still_revised(self):
        b, pub = Bucket(), Publisher(years=(2027, 2026, 2025, 2019, 2016), drop={(2027, "money"), (2027, "afre_flow"), (2027, "afre_stock")})
        run(b, pub)
        pub.asked.clear()
        out = run(b, pub, now=datetime(2027, 1, 20, 11, 10, tzinfo=timezone.utc))
        asked_years = sorted({u.split("/116319/")[1].split("/")[0] for u in pub.asked if "/116319/" in u and "index.html" in u and u != P.ROOT_PAGE})
        self.assertEqual(asked_years, ["2026", "2027"])
        self.assertEqual(out["month"], "2026-10")
        self.assertTrue(any("2027: the money table: HTTPError 404" in p for p in out["problems"]), out["problems"])

    def test_a_refusing_publisher_stops_the_run_and_the_reading_is_made_from_what_is_held(self):
        b, pub = Bucket(), Publisher()
        run(b, pub)
        before = b.doc("data/warm/china-money/panel.json.gz")
        pub2 = Publisher()
        for u in list(pub2.pages):
            pub2.fail[u] = urllib.error.HTTPError(u, 403, "Forbidden", {}, io.BytesIO(b""))
        out = run(b, pub2, now=datetime(2026, 12, 8, 11, 10, tzinfo=timezone.utc))
        self.assertFalse(out["ok"])
        self.assertEqual(out["requests"], 1, "the root refused: nothing else is asked")
        self.assertEqual(b.doc("data/warm/china-money/panel.json.gz"), before)
        doc = b.doc("data/china-money.json")
        self.assertEqual(doc["month"], "2026-10")
        self.assertIn("the statistics root: HTTPError 403", doc["problems"])
        empty = Bucket()
        out = run(empty, pub2)
        self.assertFalse(out["ok"])
        self.assertNotIn("data/china-money.json", empty.data, "with nothing held and nothing answered no reading is written")

    def test_four_refusals_in_a_row_end_the_asking(self):
        years = (2026, 2025, 2021, 2020, 2019, 2016)
        gone = {(y, k) for y in (2021, 2020) for k in ("money", "afre_flow", "afre_stock")}
        b, pub = Bucket(), Publisher(years=years, drop=gone)
        for y in years:
            pub.fail["%s%d/index.html" % (BASE, y)] = urllib.error.HTTPError("u", 502, "Bad Gateway", {}, io.BytesIO(b""))
        out = run(b, pub)
        self.assertEqual(out["requests"], 5, "the root, then four years refused: the fifth and sixth year are not asked")
        self.assertEqual(out["refused"], 4)
        self.assertEqual(out["stopped"], "the publisher turned 4 requests away in a row")
        self.assertNotIn("data/china-money.json", b.data)

    def test_a_table_of_another_year_or_a_shorter_one_is_refused_and_the_panel_keeps_what_it_had(self):
        b, pub = Bucket(), Publisher()
        run(b, pub)
        held = b.doc("data/warm/china-money/panel.json.gz")["money"]["m2"]["2026-10"]
        t = "https://www.pbc.gov.cn/diaochatongjisi/attachDir/2026/%s.htm"
        pub.pages[t % "money"] = table("2025.money.tsv")                         # the section links last year's table by mistake
        rows = read("2026.afre_flow.tsv").split("\n")
        pub.pages[t % "afre_flow"] = "<table>%s</table>" % "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % c for c in r.split("\t")) for r in rows[:12])   # cut short
        out = run(b, pub, now=datetime(2026, 12, 8, 11, 10, tzinfo=timezone.utc))
        self.assertFalse(out["ok"])
        self.assertTrue(any("2026: the money table: its months are" in p for p in out["problems"]), out["problems"])
        self.assertTrue(any("2026: the afre_flow table: 5 months where 10 are held" in p for p in out["problems"]), out["problems"])
        panel = b.doc("data/warm/china-money/panel.json.gz")
        self.assertEqual(panel["money"]["m2"]["2026-10"], held)
        self.assertEqual(len([m for m in panel["flow"]["total"] if m.startswith("2026")]), 10)

    def test_a_dry_run_writes_nothing_and_hands_back_the_reading(self):
        b, pub = Bucket(), Publisher()
        out = run(b, pub, dry=True)
        self.assertEqual(b.puts, [])
        self.assertTrue(out["dry_run"])
        self.assertEqual(out["document"]["month"], "2026-10")
        self.assertEqual(out["objects_written"], 0)

    def test_the_engine_asks_as_itself_and_names_no_key(self):
        def source(name):
            with open(os.path.join(HERE, "..", "source", name), encoding="utf-8") as fh:
                return fh.read()
        src = source("lambda_function.py")
        self.assertIn('CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"', src)
        for word in ("Mozilla", "Referer", "Origin", "api_key", "ssm", "secret"):
            self.assertNotIn(word, src)
        self.assertNotIn("\x40", src + source("pboc_tables.py") + source("china_money.py"))


if __name__ == "__main__":
    unittest.main(verbosity=1)
