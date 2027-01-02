"""justhodl-treasury-buyers: the Fed's weekly Treasury buying, auction buyers, investor classes and the GCF repo rate.

Khalid, 2026-12-12: "check if there is anything you need to add to us treasury auctions and how much treasuries fed is
buying every week and overnight repo market". The fixture is real public data as ops 7584 read it on 2026-12-12: New
York Fed SOMA holdings since 2023 and Treasury operations since June 2025, FiscalData auction results since 2025,
TGCR/SOFR since June 2025, a year of DTCC's GCF Repo Index and Treasury's investor class allotments since June 2024.
"""
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import lambda_function as E  # noqa: E402

NOW = datetime(2026, 12, 12, 22, 25, tzinfo=timezone.utc)
FX = json.loads(gzip.decompress((HERE / "fixtures" / "sources_excerpt.json.gz").read_bytes()))
DOC = E.build(FX, NOW)


class Fed(unittest.TestCase):
    def test_treasurydirect_rows_read_like_fiscaldata(self):
        td = [{"cusip": "912797TA5", "auctionDate": "2026-12-09T00:00:00", "issueDate": "2026-12-11T00:00:00", "securityType": "Bill",
               "securityTerm": "17-Week", "totalAccepted": "68000000000", "primaryDealerAccepted": "15000000000",
               "directBidderAccepted": "4000000000", "indirectBidderAccepted": "46000000000", "noncompetitiveAccepted": "3000000000",
               "somaAccepted": "1200000000", "inflationIndexSecurity": "No", "floatingRate": "No"},
              {"cusip": "912797XX0", "auctionDate": "2026-12-15T00:00:00", "totalAccepted": ""}]
        a = E.auction_rows(E.td_rows(td))
        self.assertEqual(len(a), 1, "an announced auction with no results is left out")
        self.assertEqual((a[0]["auction_date"], a[0]["issue_date"], a[0]["type"], a[0]["term"]), ("2026-12-09", "2026-12-11", "Bill", "17-Week"))
        self.assertEqual((a[0]["total"], a[0]["indirect"], a[0]["noncomp"], a[0]["soma"]), (68e9, 46e9, 3e9, 1.2e9))
        self.assertEqual(E.sec_class(a[0]), "Bills")

    def test_treasurydirect_new_field_names(self):
        td = [{"cusip": "912797WP8", "competitiveAuctionCloseDate": "2026-12-10T00:00:00", "issueDate": "2026-12-15T00:00:00",
               "securityType": "Bill", "securityTerm": "4-Week", "grandTotalParAwarded": "109863635400",
               "primaryDealersCompetitiveParAwarded": "30000000000", "directBiddersCompetitiveParAwarded": "1762440000",
               "indirectBiddersCompetitiveParAwarded": "65440555800", "subtotalNoncompetitiveParAwardedInsideOfOfferingAmount": "3241524000", "fimaNoncompetitiveParAwarded": "1900000000",
               "somaNoncompetitiveParAwarded": "9863635400", "inflationProtected": "No", "floatingRate": "No"}]
        a = E.auction_rows(E.td_rows(td))
        self.assertEqual(len(a), 1)
        self.assertEqual((a[0]["auction_date"], a[0]["total"], a[0]["indirect"], a[0]["soma"], a[0]["noncomp"]),
                         ("2026-12-10", 109863635400, 65440555800, 9863635400, 1341524000))
        self.assertFalse(a[0]["tips"])

    def test_weekly_parts_add_up(self):
        for w in DOC["fed_weekly"][:20]:
            parts = (w["bought_in_operations_bn"] - w["sold_bn"] + w["auction_addons_bn"] + w["inflation_comp_change_bn"]
                     + w["matured_not_replaced_bn"])
            self.assertAlmostEqual(parts, w["change_bn"], delta=0.06, msg=w["week"])

    def test_latest_week(self):
        w = DOC["fed_weekly"][0]
        self.assertEqual(w["week"], "2026-12-09")
        self.assertAlmostEqual(w["bill_purchases_bn"], 5.27, places=2)
        self.assertIn("2026-12-09", DOC["fed"]["headline"])

    def test_weeks_end_wednesday(self):
        self.assertEqual(E.week_end(date(2026, 12, 4)), date(2026, 12, 9))
        self.assertEqual(E.week_end(date(2026, 12, 9)), date(2026, 12, 9))

    def test_operations_deduplicated(self):
        ids = [o["id"] for o in DOC["fed_operations"]]
        self.assertEqual(len(ids), len(set(ids)))


class Auctions(unittest.TestCase):
    def test_bank_wrapper(self):
        rows = E.auction_rows({"rows": {"2026-10-15|X": FX["auctions"][0]}})
        self.assertEqual(len(rows), 1)

    def test_buyers_share_sane(self):
        allr = DOC["auction_buyers_last_year"][0]
        self.assertEqual(allr["class"], "All")
        tot = allr["dealers_pct"] + allr["direct_pct"] + allr["indirect_pct"] + allr["noncompetitive_pct"]
        self.assertTrue(90 <= tot <= 101, tot)

    def test_share_history_skips_months_without_split(self):
        a = {"auction_date": "2009-01-05", "issue_date": "2009-01-08", "type": "Note", "term": "2-Year", "cusip": "X",
             "total": 1e9, "pd": None, "direct": None, "indirect": None, "noncomp": None, "soma": None, "tips": False, "frn": False}
        self.assertIsNone(E.auction_share_history([a], "2008-01")[0]["indirect_pct"])


class InvestorClass(unittest.TestCase):
    def test_shares(self):
        ic = DOC["investor_class"]
        self.assertTrue(ic["available"])
        for w in ("all", "bills", "coupons"):
            s = sum(v["share_pct"] for v in ic["windows"][w]["last_year"].values())
            self.assertAlmostEqual(s, 100, delta=1.5, msg=w)
        self.assertGreater(ic["windows"]["coupons"]["last_year"]["investment_funds"]["share_pct"], 30)

    def test_links(self):
        got = E.current_ic_links(["/system/files/276/December-7-2026-IC-Bills.xls", "/system/files/276/December-7-2026-IC-Coupons.xls",
                                  "/system/files/276/Website-IC-allotments-Bills-Aug-2001-Sep-2009.xls",
                                  "/system/files/276/Website-PDO-4-A-Coupons-Jan-2000-Sep%202009.xls"])
        self.assertTrue(got["bills"].endswith("December-7-2026-IC-Bills.xls"))
        self.assertTrue(got["coupons"].endswith("December-7-2026-IC-Coupons.xls"))


class Repo(unittest.TestCase):
    def test_gcf_csv(self):
        txt = ("Date,MBS GCF Repo Weighted Average Rate,MBS GCF Repo Par Value,Treasury GCF Repo Weighted Average Rate,"
               "Treasury GCF Repo Par Value\n12/11/2026,4.174,120028000000,4.181,78292000000\n")
        r = E.parse_gcf(txt)
        self.assertEqual(r[0]["date"], "2026-12-11")
        self.assertAlmostEqual(r[0]["tsy_rate"], 4.181)

    def test_spread_to_tgcr(self):
        rp = DOC["repo"]
        self.assertTrue(rp["available"])
        day = [d for d in DOC["repo_days"] if d["date"] == "2026-12-10"][0]
        self.assertAlmostEqual(day["tsy_vs_tgcr_bp"], 1.4, places=1)

    def test_json_clean(self):
        json.dumps(DOC, allow_nan=False)


if __name__ == "__main__":
    unittest.main(verbosity=1)
