"""justhodl-early-warning: each reading's parser, and the run that keeps one publisher's silence from stopping the rest.

The owner, 2026-12-10: "Next keep exploring free data we should add to my system ... early warnings of an upcoming
financial crisis, dollar shortage, global liquidity crisis and black swans", then "All ten". The sample lines below
copy the layouts the publishers served to ops 7346 and 7347 on 2026-12-10 (a few rows each, numbers as served).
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
import ew_common as C  # noqa: E402
import ew_hazards as H  # noqa: E402
import ew_industry as I  # noqa: E402
import ew_money as M  # noqa: E402
import lambda_function as E  # noqa: E402

NOW = datetime(2026, 12, 11, 4, 30, tzinfo=timezone.utc)


def xlsx(sheets):
    """A minimal .xlsx: {sheet name: [[cell, ...], ...]} with inline strings and numbers."""
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr("xl/workbook.xml", '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>%s</sheets></workbook>'
                   % "".join('<sheet name="%s" sheetId="%d" r:id="rId%d"/>' % (n, i + 1, i + 1) for i, n in enumerate(sheets)))
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">%s</Relationships>'
                   % "".join('<Relationship Id="rId%d" Target="worksheets/sheet%d.xml"/>' % (i + 1, i + 1) for i in range(len(sheets))))
        for i, rows in enumerate(sheets.values()):
            body = ""
            for r, row in enumerate(rows):
                cells = ""
                for c, v in enumerate(row):
                    ref = "%s%d" % (chr(65 + c) if c < 26 else "A" + chr(65 + c - 26), r + 1)
                    if isinstance(v, (int, float)):
                        cells += '<c r="%s"><v>%s</v></c>' % (ref, v)
                    elif v != "":
                        cells += '<c r="%s" t="inlineStr"><is><t>%s</t></is></c>' % (ref, v)
                body += '<row r="%d">%s</row>' % (r + 1, cells)
            z.writestr("xl/worksheets/sheet%d.xml" % (i + 1), '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>%s</sheetData></worksheet>' % body)
    return out.getvalue()


class Memory:
    def __init__(self, data=None):
        self.data, self.puts = dict(data or {}), []

    def get_object(self, Bucket, Key):
        if Key not in self.data:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.data[Key]), "LastModified": NOW}

    def put_object(self, Bucket, Key, Body, **kw):
        self.data[Key] = Body
        self.puts.append(Key)

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "Size": len(v), "LastModified": NOW, "ETag": str(len(v))} for k, v in sorted(self.data.items()) if k.startswith(Prefix)]}


def quarters(n, start=1990, base=100.0, grow=0.01):
    out, v = [], base
    for i in range(n):
        out.append(["%d-%02d-01" % (start + i // 4, (i % 4) * 3 + 1), v])
        v *= 1 + grow
    return out


GLI_HEAD = "FREQ,CURR_DENOM,BORROWERS_CTY,BORROWERS_SECTOR,LENDERS_SECTOR,L_POS_TYPE,L_INSTR,UNIT_MEASURE,TITLE,UNIT_MULT,DECIMALS,COLLECTION,AVAILABILITY,TIME_PERIOD,OBS_VALUE,OBS_STATUS,OBS_PRE_BREAK,OBS_CONF"


def gli_csv(usd_yoy_last):
    lines = [GLI_HEAD]
    for i, q in enumerate(["2024-Q1", "2024-Q2", "2024-Q3", "2024-Q4", "2025-Q1", "2025-Q2", "2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2"]):
        yoy = 6.0 if q != "2026-Q2" else usd_yoy_last
        lines.append('Q,USD,3P,N,A,I,B,771,"USD credit, ex US",0,2,,A,%s,%s,A,,F' % (q, yoy))
        lines.append("Q,USD,3P,N,A,I,B,USD,USD credit ex US,9,2,,A,%s,%s,A,,F" % (q, 13000 + i * 10))
        lines.append("Q,USD,4T,N,A,I,B,771,USD credit EM,0,2,,A,%s,%s,A,,F" % (q, 3.0))
        lines.append("Q,USD,RU,N,A,I,B,771,Russia,0,2,,A,%s,-17.5,A,,F" % q)
    return "\n".join(lines).encode()


SAFE_PAGE = ("<html><body><h1>SAFE Releases Data ... in June 2026</h1><p>As shown in the statistics of the State Administration of Foreign "
             "Exchange (SAFE), in June 2026, the amount of foreign exchange settlement and sales by banks was RMB 2029.9 billion and RMB 1643.7 "
             "billion, respectively. In the US dollar terms, in June 2026, the amount of foreign exchange settlement and sales by banks was USD 297.8 "
             "billion and USD 241.2 billion, respectively. During January to June 2026, the accumulative amount of foreign exchange settlement and sales "
             "by banks was USD 1565.4 billion and USD 1294.2 billion, respectively. In the US dollar terms, in June 2026, the amount of cross-border "
             "receipts and payments by non-banking sectors was USD 894.3 billion and USD 857.2 billion, respectively.</p></body></html>")


def bfs_csv():
    lines = ["sa,naics_sector,series,geo,year,jan,feb,mar,apr,may,jun,jul,aug,sep,oct,nov,dec"]
    for year in range(2006, 2027):
        for sector, grow in (("TOTAL", 1.0), ("NAICS51", 1.0), ("NAICS23", 1.0)):
            for series in ("BA_BA", "BA_HBA", "BA_WBA"):
                vals = []
                for m in range(12):
                    if year == 2026 and m >= 10:
                        vals.append("")
                        continue
                    v = 1000 + (year - 2006) * 10 + (m % 3)
                    if sector == "NAICS51" and year == 2026 and m >= 7:
                        v *= 1.6
                    vals.append(str(round(v)))
                lines.append(",".join(["A", sector, series, "US", str(year)] + vals))
        lines.append(",".join(["U", "TOTAL", "BA_HBA", "US", str(year)] + ["5"] * 12))
        lines.append(",".join(["A", "TOTAL", "BA_HBA", "TX", str(year)] + ["7"] * 12))
    return "\n".join(lines).encode()


class Common(unittest.TestCase):
    def test_numbers_and_months(self):
        self.assertEqual([C.number(x) for x in ("1,234.5", "-", "x", "NA", "", None, "7")], [1234.5, None, None, None, None, None, 7.0])
        self.assertEqual((C.shift_month("2026-01", -1), C.shift_month("2025-12", 13), C.quarter_key("2026-07-01"), C.quarter_key("2026-Q3")),
                         ("2025-12", "2027-01", "2026-Q3", "2026-Q3"))
        self.assertEqual(C.shift_quarter("2026-Q1", -1), "2025-Q4")
        series = {C.shift_month("2026-06", -i): 100.0 for i in range(24)}
        series.update({"2026-04": 120.0, "2026-05": 120.0, "2026-06": 120.0})
        self.assertEqual(C.rolling_yoy(series)["2026-06"], 20.0)
        self.assertIsNone(C.zscore(1.0, [1.0] * 5))

    def test_the_workbook_reader_reads_inline_strings_and_numbers(self):
        book = C.workbook(xlsx({"季調・月次": [["", "2005", "4", 2171534.97], ["x", "y"]]}))
        self.assertEqual(book["季調・月次"][0], ["", "2005", "4", "2171534.97"])
        with self.assertRaises(C.Shape):
            C.workbook(b"\xd0\xcf\x11\xe0old xls")


class Money(unittest.TestCase):
    def test_bank_funding_reads_fhlb_and_failures(self):
        rows = quarters(60, grow=0.01)
        rows[-1][1] = rows[-2][1] * 1.30
        web = {"fred:BOGZ1FL763169330Q": {"obs": rows}, "fred:BOGZ1FL403069330Q": {"obs": quarters(60)}}
        fails = {"data": [{"data": {"NAME": "UNITED FIDELITY BANK FSB", "FAILDATE": "11/27/2026", "CITYST": "EVANSVILLE, IN", "QBFASSET": 5915451, "QBFDEP": 5369687, "COST": None, "CERT": 29566, "RESTYPE1": "PA"}},
                          {"data": {"NAME": "NANO BANC", "FAILDATE": "9/25/2026", "CITYST": "IRVINE, CA", "QBFASSET": 736172, "QBFDEP": 685846, "COST": 114106, "CERT": 58590, "RESTYPE1": "PA"}}]}
        years = {"data": [{"data": {"FAILYR": "2023", "count": 5, "sum_QBFASSET": 548000000}}, {"data": {"FAILYR": "1934", "count": 9, "sum_QBFASSET": 2661}}]}

        def get(url, most=0):
            if "fred:" in url:
                return json.dumps(web[url.split("id=")[1]]).encode()
            return json.dumps(years if "agg_by" in url else fails).encode()
        doc, keep = M.bank_funding(get, {}, {"now": NOW, "resolver": "https://store"})
        self.assertEqual(doc["failures"]["last_12_months"], {"count": 2, "assets_usd_bn": 6.65})
        self.assertEqual(list(doc["failures"]["by_year"]), ["2023"])
        self.assertTrue(any("FHLB borrowing is up" in f["text"] for f in doc["flags"]))
        self.assertEqual(doc["fhlb"]["BOGZ1FL763169330Q"]["quarter"], "2004-Q4")

    def test_bank_funding_falls_back_to_fred_csv(self):
        rows = quarters(60)
        csv_text = "observation_date,X\n" + "\n".join("%s,%s" % (d, v) for d, v in rows) + "\n2026-10-01,.\n"
        fails = {"data": [{"data": {"NAME": "B", "FAILDATE": "11/27/2026", "QBFASSET": 1000, "QBFDEP": 900}}]}
        asked = []

        def get(url, most=0):
            asked.append(url)
            if "fred:" in url:
                raise C.Refused("status 429 from store")
            if "fredgraph" in url:
                return csv_text.encode()
            return json.dumps({"data": []} if "agg_by" in url else fails).encode()
        doc, _ = M.bank_funding(get, {}, {"now": NOW, "resolver": "https://store"})
        self.assertEqual(doc["fhlb"]["BOGZ1FL763169330Q"]["quarter"], "2004-Q4")
        self.assertEqual(sum("fredgraph" in u for u in asked), 2)

    def test_global_liquidity_flags_a_shrinking_dollar(self):
        doc, _ = M.global_liquidity(lambda url, most=0: gli_csv(-1.2), {}, {})
        usd = doc["series"]["usd_3P"]
        self.assertEqual((usd["quarter"], usd["yoy_pct"], usd["credit_usd_bn"], usd["yoy_pct_4q_ago"]), ("2026-Q2", -1.2, 13090.0, 6.0))
        self.assertEqual(doc["flags"][0]["level"], "alert")
        doc, _ = M.global_liquidity(lambda url, most=0: gli_csv(5.5), {}, {})
        self.assertEqual(doc["flags"], [])
        with self.assertRaises(C.Shape):
            M.global_liquidity(lambda url, most=0: b"a,b\n1,2", {}, {})

    def test_a_safe_release_gives_the_month_in_dollars_and_yuan(self):
        month, f = M.safe_release(SAFE_PAGE)
        self.assertEqual(month, "2026-06")
        self.assertEqual((f["fx_settlement_usd_bn"], f["fx_sales_usd_bn"], f["fx_settlement_rmb_bn"], f["cross_border_receipts_usd_bn"]), (297.8, 241.2, 2029.9, 894.3))
        listing = '<a href="/en/2026/0717/2435.html" title="x">SAFE Releases Data on Foreign Exchange Settlement and Sales by Banks and Data on...</a><a href="/en/2026/0907/2460.html">SAFE Releases Data on China\'s Foreign Exchange Reserve</a>'
        asked = []

        def get(url, most=0):
            asked.append(url)
            return (listing if "DataInterpretation" in url else SAFE_PAGE).encode()
        doc, keep = M.safe_fx(get, {}, {"pause": lambda: None})
        self.assertEqual((doc["latest"]["net_settlement_usd_bn"], keep["pages"]), (56.6, {"/en/2026/0717/2435.html": "2026-06"}))
        self.assertEqual(sum(1 for u in asked if "DataInterpretation" in u), 4)
        asked.clear()
        doc, keep = M.safe_fx(get, keep, {"pause": lambda: None})
        self.assertEqual(asked, ["https://www.safe.gov.cn/en/DataInterpretation/index.html"])

    def test_cofer_reads_the_dollar_share_from_the_bank(self):
        series = '<Series COUNTRY="G001" INDICATOR="AFXRA" FXR_CURRENCY="CI_USD" TYPE_OF_TRANSFORMATION="SHRO_PT" FREQUENCY="Q" SCALE="0">%s</Series>' % "".join(
            '<Obs TIME_PERIOD="%d-Q%d" OBS_VALUE="%s"/>' % (2020 + i // 4, i % 4 + 1, 60 - i * 0.5) for i in range(26))
        s3 = Memory({M.COFER_KEY: gzip.compress(("<x>%s</x>" % series).encode())})
        doc, _ = M.cofer(None, {}, {"s3": s3, "bucket": "b"})
        self.assertEqual((doc["as_of"], doc["shares"]["USD"]["share_pct"], doc["shares"]["USD"]["change_1y_pts"]), ("2026-Q2", 47.5, -2.0))
        self.assertTrue(doc["flags"])


class Industry(unittest.TestCase):
    def test_business_formation_names_the_industry_that_is_taking_off(self):
        doc, _ = I.business_formation(lambda url, most=0: bfs_csv(), {}, {})
        self.assertEqual(doc["as_of"], "2026-10")
        info = next(s for s in doc["sectors"] if s["sector"] == "51")
        self.assertGreater(info["high_propensity_3m_yoy_pct"], 50)
        self.assertEqual(doc["sectors"][0]["sector"], "51")
        self.assertTrue(any("Information" in f["text"] for f in doc["flags"]))

    def test_machinery_orders_read_both_workbooks_and_skip_them_when_unchanged(self):
        rows = [["", "", "", "Total"]] + [["", str(2005 + i // 12), str(i % 12 + 1)] + [1000.0 * (1.3 if i >= 246 else 1.0)] * 13 for i in range(252)]
        kinds = [["", "", "", "Boilers"]] + [["", str(2005 + i // 12), str(i % 12 + 1)] + [500.0] * 10 for i in range(252)]
        books = {"x/2609chouki-1.xlsx": xlsx({"表紙": [["Machinery"]], "季調・月次": rows, "季調・四半期": [["q"]]}),
                 "x/2609chouki-2.xlsx": xlsx({"大分類、原系列・月次": kinds})}
        index = '<a href="../../../jp/stat/juchu/2026/2609chouki-1.xlsx">1</a><a href="../../../jp/stat/juchu/2026/2609chouki-2.xlsx">2</a>'
        asked = []

        def get(url, most=0):
            asked.append(url)
            if url.endswith("juchu-e.html"):
                return index.encode()
            return books["x/" + url.rsplit("/", 1)[1]]
        doc, keep = I.machinery_orders(get, {}, {"pause": lambda: None})
        self.assertEqual(doc["as_of"], "2025-12")
        self.assertEqual(doc["series"]["core_private_ex_volatile"]["3m_yoy_pct"], 30.0)
        self.assertTrue(any(f["level"] == "boom" for f in doc["flags"]))
        self.assertIn("https://www.esri.cao.go.jp/jp/stat/juchu/2026/2609chouki-1.xlsx", asked)
        asked.clear()
        I.machinery_orders(get, keep, {"pause": lambda: None})
        self.assertEqual(len(asked), 1)

    def test_form_d_counts_new_notices_by_industry_from_the_bank(self):
        def quarter(n_tech):
            out = io.BytesIO()
            with zipfile.ZipFile(out, "w") as z:
                sub = ["ACCESSIONNUMBER\tFILING_DATE\tSUBMISSIONTYPE"] + ["%d\t01-JAN-2026\tD" % i for i in range(n_tech + 10)] + ["999\t01-JAN-2026\tD/A"]
                off = ["ACCESSIONNUMBER\tINDUSTRYGROUPTYPE\tTOTALAMOUNTSOLD"] + ["%d\tOther Technology\t1000000" % i for i in range(n_tech)] + \
                      ["%d\tReal Estate\t500000" % i for i in range(n_tech, n_tech + 10)] + ["999\tOther Technology\t9"]
                z.writestr("2026q1_d/FORMDSUBMISSION.tsv", "\n".join(sub))
                z.writestr("2026q1_d/OFFERING.tsv", "\n".join(off))
            return out.getvalue()
        data = {}
        for y in range(2016, 2027):
            data["sec-datasets/raw/formd/%dq1_d.zip" % y] = quarter(60 + (y - 2016) * 2 if y < 2026 else 200)
        doc, keep = I.form_d(None, {}, {"s3": Memory(data), "bucket": "b", "late": lambda: False})
        tech = next(r for r in doc["industries"] if r["industry"] == "Other Technology")
        self.assertEqual((doc["as_of"], tech["new_notices"], tech["amount_sold_usd_mn"]), ("2026-Q1", 200, 200.0))
        self.assertTrue(doc["flags"] and "Other Technology" in doc["flags"][0]["text"])
        doc2, keep2 = I.form_d(None, keep, {"s3": Memory(data), "bucket": "b", "late": lambda: False})
        self.assertEqual(doc2["quarters_read_this_run"], 0)

    def test_jodi_keeps_crude_flows_and_compares_matched_countries(self):
        head = "REF_AREA,TIME_PERIOD,ENERGY_PRODUCT,FLOW_BREAKDOWN,UNIT_MEASURE,OBS_VALUE,ASSESSMENT_CODE"
        def year(y, cn):
            rows = [head]
            for a in ["SA", "CN"] + ["Z%d" % i for i in range(40)]:
                for m in range(1, 13):
                    rows.append("%s,%d-%02d,CRUDEOIL,INDPROD,KBD,%s,1" % (a, y, m, 100))
                    rows.append("%s,%d-%02d,CRUDEOIL,INDPROD,KBBL,x,1" % (a, y, m))
                    rows.append("%s,%d-%02d,NGL,INDPROD,KBD,5,1" % (a, y, m))
            for m in range(1, 13):
                rows.append("CN,%d-%02d,CRUDEOIL,TOTIMPSB,KBD,%s,1" % (y, m, cn))
            return "\n".join(rows).encode()
        asked = []

        def get(url, most=0):
            asked.append(url.rsplit("/", 1)[1])
            name = url.rsplit("/", 1)[1][:-4]
            if name == "primaryyear2026":
                return year(2026, 8000)
            if name == "2025":
                return year(2025, 10000)
            raise C.Refused("status 404")
        doc, keep = I.jodi_oil(get, {}, {"now": NOW, "pause": lambda: None})
        self.assertEqual(doc["as_of"], "2026-12")
        self.assertEqual(doc["matched_country_totals"]["asian_buyers_imports"]["yoy_pct"], -20.0)
        self.assertTrue(any("imported" in f["text"] for f in doc["flags"]))
        self.assertEqual(asked[:2], ["primaryyear2026.csv", "2025.csv"])


class Hazards(unittest.TestCase):
    def test_a_quake_in_taiwan_is_flagged_with_why_it_matters(self):
        feed = {"features": [{"id": "a", "properties": {"mag": 6.8, "place": "Hualien, Taiwan", "time": 1796925672412, "alert": None},
                              "geometry": {"coordinates": [121.6, 23.9, 10]}},
                             {"id": "b", "properties": {"mag": 4.7, "place": "Tibet", "time": 1796925672412}, "geometry": {"coordinates": [82.4, 33.8, 10]}}]}
        doc, _ = H.earthquakes(lambda url, most=0: json.dumps(feed).encode(), {}, {"stamp": "2026-12-11T04:30:00Z"})
        self.assertEqual((doc["count_m45_week"], doc["notable"][0]["zone"]), (2, "taiwan"))
        self.assertIn("leading-edge chips", doc["flags"][0]["text"])

    def test_gdacs_is_asked_only_inside_its_visiting_hours(self):
        feats = {"features": [{"properties": {"eventtype": "TC", "name": "Cyclone X", "alertlevel": "Red", "country": "Taiwan", "fromdate": "2026-12-09T00:00:00",
                                              "todate": "2026-12-10T00:00:00", "iscurrent": "true"}, "geometry": {"coordinates": [121.0, 23.0]}}]}
        asked = []

        def get(url, most=0):
            asked.append(url)
            return json.dumps(feats).encode()
        doc, keep = H.disasters(get, {}, {"now": NOW, "stamp": "2026-12-11T04:30:00Z"})
        self.assertEqual((len(asked), doc["events"][0]["zone"], doc["flags"][0]["level"]), (1, "taiwan", "alert"))
        late = {"now": datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc), "stamp": "x"}
        self.assertEqual(H.disasters(get, keep, late)[0], doc)
        self.assertEqual(len(asked), 1)
        with self.assertRaises(C.Shape):
            H.disasters(get, {}, late)

    def test_the_cyber_catalog_counts_what_is_new(self):
        v = [{"cveID": "CVE-%d" % i, "vendorProject": "Microsoft" if i % 2 else "Cisco", "dateAdded": "2026-12-%02d" % (1 + i % 10), "knownRansomwareCampaignUse": "Known" if i < 3 else "Unknown"} for i in range(30)]
        v += [{"cveID": "OLD-%d" % i, "vendorProject": "Old", "dateAdded": "2026-03-01"} for i in range(24)]
        doc, _ = H.exploited_vulnerabilities(lambda url, most=0: json.dumps({"dateReleased": "2026-12-10T20:24:02Z", "vulnerabilities": v}).encode(), {}, {"now": NOW})
        self.assertEqual((doc["added_30_days"], doc["ransomware_last_30_days"], doc["top_vendors_30_days"][0][1]), (30, 3, 15))
        self.assertTrue(doc["flags"])

    def test_the_f2_reader_labels_the_national_total(self):
        sheets = {"F-2": [["Table F-2"], ["", "", "Business Filings", "", "Nonbusiness Filings"], ["Circuit and District", "Total Filings", "Total", "Chapter 11", "Total"],
                          ["TOTAL", "130,000", "6,000", "2,100", "124,000"], ["DC", "100", "5", "1", "95"]]}
        labels = H._totals(sheets)
        self.assertEqual(labels[0], ["Total Filings", 130000.0])
        self.assertEqual(labels[2], ["Business Filings Chapter 11", 2100.0])


class Outages(unittest.TestCase):
    RADAR = {"success": True, "result": {"annotations": [
        {"startDate": "2026-12-08T10:00:00Z", "endDate": None, "locations": ["TW"], "locationsDetails": [{"code": "TW", "name": "Taiwan"}],
         "asns": [1, 2], "scope": "Taiwan", "description": "Undersea cable damage", "outage": {"outageCause": "CABLE_CUT", "outageType": "NATIONWIDE"}},
        {"startDate": "2026-12-06T01:00:00Z", "endDate": "2026-12-06T05:00:00Z", "locations": ["FR"], "asns": [],
         "outage": {"outageCause": "POWER_OUTAGE", "outageType": "REGIONAL"}},
        {"startDate": "2026-11-20T01:00:00Z", "endDate": "2026-11-21T05:00:00Z", "locations": ["IR"], "asns": [],
         "outage": {"outageCause": "GOVERNMENT_DIRECTED", "outageType": "NATIONWIDE"}}]}}

    def test_without_the_owners_token_the_reading_waits_and_asks_nothing(self):
        asked = []
        with self.assertRaises(C.Waiting):
            H.internet_outages(lambda *a, **k: asked.append(a), {}, {"now": NOW, "secret": lambda name: ""})
        with self.assertRaises(C.Waiting):
            H.internet_outages(lambda *a, **k: asked.append(a), {}, {"now": NOW})
        self.assertEqual(asked, [])

    def test_with_the_token_it_reads_the_past_week_and_flags_watched_countries(self):
        seen = []
        def get(url, most=0, headers=None):
            seen.append((url, headers))
            return json.dumps(self.RADAR).encode()
        doc, _ = H.internet_outages(get, {}, {"now": NOW, "secret": lambda name: "tok" if name == "/justhodl/cloudflare-radar-token" else ""})
        self.assertEqual(seen[0][1], {"Authorization": "Bearer tok"})
        self.assertTrue(seen[0][0].startswith("https://api.cloudflare.com/client/v4/radar/annotations/outages?"))
        self.assertEqual((doc["past_week"], doc["ongoing"]), (2, 1))
        self.assertEqual([r["countries"] for r in doc["watched_countries"]], [["TW"]])
        self.assertIn("Taiwan", doc["flags"][0]["text"])
        self.assertNotIn("tok", json.dumps(doc))
        self.assertIn("CC BY-NC", doc["credit"])

    def test_a_waiting_reading_is_not_a_problem_and_writes_nothing(self):
        s3 = Memory()
        out, overview = E.run(s3, lambda url, most=0, headers=None: b"", NOW, only=["internet-outages"], log=lambda *a: None,
                              clock=lambda: 0, sleep=lambda s: None, secret_reader=lambda name: "")
        self.assertEqual((out["waiting"], out["problems"], out["requests"]), (["internet-outages"], [], 0))
        self.assertNotIn("data/early-warning/internet-outages.json", s3.puts)
        self.assertIn("waiting", overview["sections"]["internet-outages"])

    def test_the_overview_carries_each_sources_credit_with_its_flags(self):
        radar = json.dumps(Outages.RADAR).encode()
        out, overview = E.run(Memory(), lambda url, most=0, headers=None: radar, NOW, only=["internet-outages"], log=lambda *a: None,
                              clock=lambda: 0, sleep=lambda s: None, secret_reader=lambda name: "tok")
        sec = overview["sections"]["internet-outages"]
        self.assertIn("Cloudflare Radar", sec["credit"])
        self.assertTrue(overview["flags"] and all("Cloudflare Radar" in f["credit"] for f in overview["flags"]))


class Run(unittest.TestCase):
    def web(self, fail=()):
        def fetch(url, most=0):
            for f in fail:
                if f in url:
                    raise C.Refused("status 503")
            if "usgs" in url:
                return json.dumps({"features": []}).encode()
            if "cisa" in url:
                return json.dumps({"dateReleased": "2026-12-10", "vulnerabilities": [{"cveID": "C", "dateAdded": "2026-12-01"}]}).encode()
            if "bis.org" in url:
                return gli_csv(4.0)
            raise C.Refused("status 404")
        return fetch

    def test_a_busy_answer_is_asked_again(self):
        calls, waits = [], []

        def fetch(url, most=0):
            calls.append(url)
            if "usgs" in url and len(calls) < 3:
                raise C.Refused("status 429 from usgs")
            if "usgs" in url:
                return json.dumps({"features": []}).encode()
            raise C.Refused("status 404 from x")
        ticks = iter(range(0, 100000, 2))
        out, overview = E.run(Memory(), fetch, NOW, only=["earthquakes"], log=lambda *a: None, clock=lambda: next(ticks), sleep=waits.append)
        self.assertTrue(overview["sections"]["earthquakes"]["ok"])
        self.assertEqual(waits[:2], list(E.RETRY_WAITS))

    def test_one_silent_publisher_does_not_stop_the_others_and_unchanged_files_are_not_rewritten(self):
        s3, ticks = Memory(), iter(range(0, 100000, 2))
        clock = lambda: next(ticks)
        out, overview = E.run(s3, self.web(), NOW, only=["earthquakes", "cyber", "global-liquidity", "bank-funding"], log=lambda *a: None, clock=clock, sleep=lambda s: None)
        self.assertEqual((out["sections_ok"], out["sections"]), (3, 4))
        self.assertFalse(overview["sections"]["bank-funding"]["ok"])
        self.assertIn("data/early-warning/earthquakes.json", s3.puts)
        self.assertIn("data/early-warning.json", s3.puts)
        first = len(s3.puts)
        E.run(s3, self.web(), NOW, only=["earthquakes", "cyber", "global-liquidity", "bank-funding"], log=lambda *a: None, clock=clock, sleep=lambda s: None)
        self.assertEqual(s3.puts[first:], ["data/warm/early-warning/_state.json"])
        out, overview = E.run(s3, self.web(fail=("bis.org",)), NOW, only=["global-liquidity"], log=lambda *a: None, clock=clock, sleep=lambda s: None)
        kept = overview["sections"]["global-liquidity"]
        self.assertEqual((kept["ok"], kept["headline"] is not None, overview["sections"]["earthquakes"]["ok"]), (False, True, True))

    def test_a_dry_run_writes_nothing_and_requests_are_paced(self):
        s3, slept = Memory(), []
        ticks = iter(range(0, 1000))
        E.run(s3, self.web(), NOW, dry=True, only=["earthquakes", "cyber"], log=lambda *a: None, clock=lambda: next(ticks) * 0.1, sleep=slept.append)
        self.assertEqual(s3.puts, [])
        self.assertTrue(slept and all(0 < s <= E.PACE for s in slept))

    def test_the_engine_asks_only_its_named_publishers_with_an_honest_name(self):
        hosts = set()
        for name in ("lambda_function.py", "ew_money.py", "ew_industry.py", "ew_hazards.py"):
            text = (HERE.parent / "source" / name).read_text(encoding="utf-8")
            self.assertNotIn("Mozilla", text)
            hosts |= set(re.findall(r"https?://([a-z0-9.-]+)", text))
        self.assertEqual(hosts - {"justhodl.ai"}, {"justhodl-data-proxy.raafouis.workers.dev", "api.fdic.gov", "stats.bis.org", "www.safe.gov.cn",
                                                     "www.census.gov", "www.esri.cao.go.jp", "www.jodidata.org", "earthquake.usgs.gov", "www.gdacs.org",
                                                     "www.cisa.gov", "www.uscourts.gov", "api.cloudflare.com", "fred.stlouisfed.org"})
        self.assertIn('CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"', (HERE.parent / "source" / "lambda_function.py").read_text(encoding="utf-8"))
        for _, _, public, warm in E.SECTIONS:
            self.assertTrue(public.startswith("data/early-warning/"))
            self.assertTrue(warm is None or warm.startswith("data/warm/early-warning/"))


if __name__ == "__main__":
    unittest.main(verbosity=1)
