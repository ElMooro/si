"""justhodl-event-desk pure logic tests (no network). Run: python3 tests/run_tests.py"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import ed_build as B  # noqa: E402

TENDER = ("Rosemont ... is offering to purchase all of the issued and outstanding shares of common stock, par value $0.0001 per share "
          "(the “ Shares ”), of Aytu BioPharma, Inc, in exchange for $2.70 per Share, net to the stockholder in cash, without interest "
          "(the “ Offer Price ”). The Offer will expire at one minute after 11:59 p.m., Eastern Time, on December 23, 2026, unless extended.")
CASH_MERGER = ("If the merger is consummated, you will be entitled to receive $175.00 in cash, without interest and subject to any "
               "applicable withholding of taxes, for each share of Company common stock. The merger is expected to close in the first "
               "quarter of 2027. On November 20, 2026, the last trading day prior to the public announcement of the merger, the closing price was $140.10.")
STOCK = ("each share of common stock of Range will be converted into the right to receive 0.987 (the “Exchange Ratio”) of a share of "
         "common stock, no par value, of EQT (“EQT common stock”). Based on the closing price ... the 0.987 Exchange Ratio represented approximately $54. "
         "The merger is expected to be completed in the second half of 2027.")
STOCK2 = ("holders will receive 0.7463 shares (the “exchange ratio” and such shares, the “merger consideration”) of Hancock Whitney common stock "
          "for each share of Trustmark common stock they own.")
MIXED = ("each share will be converted into the right to receive $11.25 in cash, without interest, and 0.1442 shares of Repligen Common Stock "
         "(the “Exchange Ratio”), subject to adjustment.")
ELECT = ("will be converted into the right to receive, at your election: (i) $65.00 in cash, without interest (the “Cash Consideration”); "
         "(ii) 0.3372 (the “Stock Exchange Ratio”) shares of DoorDash Class A common stock, par value $0.00001 per share.")
PROXY_NOISE = "a proposal to decrease the par value of the common stock from $0.50 per share to $0.01 per share and the Preferred Stock Proposal"


class T(unittest.TestCase):
    def test_clean(self):
        self.assertEqual(B.clean(b"<p>A&nbsp;&amp; B</p><script>x</script> $ 2.70"), " A & B $2.70")

    def test_tender_terms_and_expiry(self):
        x = B.parse_terms(TENDER)
        self.assertEqual((x["kind"], x["cash"], x["ratio"]), ("cash", 2.7, None))
        d, w = B.parse_close(TENDER, B.date(2026, 11, 25))
        self.assertEqual(d, "2026-12-26")

    def test_cash_merger_close_and_unaffected(self):
        x = B.parse_terms(CASH_MERGER)
        self.assertEqual((x["kind"], x["cash"]), ("cash", 175.0))
        self.assertEqual(B.parse_close(CASH_MERGER, B.date(2026, 12, 14))[0], "2027-03-31")
        self.assertEqual(B.parse_unaffected(CASH_MERGER), "2026-11-20")

    def test_stock_deals(self):
        x = B.parse_terms(STOCK)
        self.assertEqual((x["kind"], x["ratio"]), ("stock", 0.987))
        self.assertIn("EQT", x["acquirer_name"])
        self.assertEqual(B.parse_close(STOCK, B.date(2026, 12, 14))[0], "2027-12-31")
        y = B.parse_terms(STOCK2)
        self.assertEqual((y["kind"], y["ratio"], y["acquirer_name"]), ("stock", 0.7463, "Hancock Whitney"))

    def test_mixed_and_election(self):
        x = B.parse_terms(MIXED)
        self.assertEqual((x["kind"], x["cash"], x["ratio"], x["acquirer_name"]), ("cash and stock", 11.25, 0.1442, "Repligen"))
        y = B.parse_terms(ELECT)
        self.assertEqual((y["kind"], y["cash"], y["ratio"]), ("election", 65.0, 0.3372))
        self.assertTrue(y["election"])

    def test_par_values_are_not_terms(self):
        self.assertIsNone(B.parse_terms(PROXY_NOISE)["kind"])

    def test_price_deal_odds(self):
        # offer 50 cash, unaffected 30, S&P flat, price 46 -> odds (46-30)/(50-30) = 80%
        r = B.price_deal(46.0, 50.0, None, None, 30.0, 100.0, 100.0, "2027-06-30", "2026-12-17")
        self.assertEqual(r["implied_odds_pct"], 80.0)
        self.assertAlmostEqual(r["spread_pct"], 8.7, places=1)
        self.assertEqual(r["premium_pct"], 66.7)
        self.assertGreater(r["annualized_pct"], r["spread_pct"])
        # S&P down 10% since -> downside 27 -> (46-27)/(50-27)
        r2 = B.price_deal(46.0, 50.0, None, None, 30.0, 100.0, 90.0, None, "2026-12-17")
        self.assertAlmostEqual(r2["implied_odds_pct"], round(100 * 19 / 23, 1))
        self.assertIsNone(r2["annualized_pct"])

    def test_price_deal_stock_needs_acquirer_and_flags(self):
        self.assertIn("acquirer price missing", B.price_deal(10, None, 0.5, None, 8, 1, 1, None, "2026-12-17")["flags"])
        r = B.price_deal(52.0, 0, 1.0, 50.0, 40.0, 1, 1, "2027-01-30", "2026-12-17")
        self.assertEqual(r["implied_odds_pct"], 100.0)
        self.assertTrue(any("above" in f for f in r["flags"]))

    def test_cash_plus_one_share(self):
        t = ("each share of Norfolk Southern common stock will be converted into the right to receive $88.82 in cash, without "
             "interest, and one share of Union Pacific common stock, par value $2.50")
        r = B.parse_terms(t)
        self.assertEqual((r["kind"], r["cash"], r["ratio"], r["acquirer_name"]), ("cash and stock", 88.82, 1.0, "Union Pacific"))

    def test_simple_carry_and_suspect_terms(self):
        r = B.price_deal(100.0, 103.0, None, None, 80.0, 1, 1, "2026-12-20", "2026-12-17")
        self.assertEqual(r["annualized_pct"], round(3.0 * 365 / 30, 1))   # 3 days to close still annualised over 30
        self.assertTrue(B.price_deal(134.27, 53.0, None, None, 100, 1, 1, None, "2026-12-17").get("suspect"))
        self.assertFalse(B.price_deal(46.0, 50.0, None, None, 30.0, 1, 1, None, "2026-12-17").get("suspect"))
        self.assertTrue(B.price_deal(1.06, 0.65, None, None, 0.5, 1, 1, None, "2026-12-17").get("suspect"))

    def test_subject_ciks(self):
        sg = ("<SUBMISSION>\n<SUBJECT-COMPANY>\n<COMPANY-DATA>\n<CONFORMED-NAME>Target Co\n<CIK>0001657312\n</COMPANY-DATA>\n"
              "<FILED-BY>\n<COMPANY-DATA>\n<CONFORMED-NAME>Merck\n<CIK>0000310158\n")
        self.assertEqual(B.subject_ciks(sg), {"1657312"})
        txt = "SUBJECT COMPANY: COMPANY DATA: CENTRAL INDEX KEY: 0000012345 FILED BY: COMPANY DATA: CENTRAL INDEX KEY: 0000099999"
        self.assertEqual(B.subject_ciks(txt), {"12345"})
        self.assertEqual(B.subject_ciks("<FILER>\n<CIK>0000000001\n"), set())

    def test_jump_day_and_close_on(self):
        rows = [["2026-01-0%d" % i, p] for i, p in enumerate([10, 10.1, 10.0, 13.5, 13.6, 13.6], start=1)]
        self.assertEqual(B.jump_day(rows, "2026-01-06"), ("2026-01-03", 10.0))
        self.assertEqual(B.close_on(rows, "2026-01-04"), ("2026-01-04", 13.5))

    def test_names_to_tickers(self):
        titles = {B.norm_name("Hancock Whitney Corp"): "HWC", B.norm_name("EQT CORP"): "EQT", B.norm_name("Repligen Corporation"): "RGEN"}
        self.assertEqual(B.match_ticker("Hancock Whitney", titles), "HWC")
        self.assertEqual(B.match_ticker("EQT", titles), "EQT")
        self.assertEqual(B.match_ticker("Repligen", titles), "RGEN")
        self.assertIsNone(B.match_ticker("Nobody Here", titles))

    def test_year_table_partial_year_change(self):
        cols = ["month", "mergers", "tenders"]
        monthly = [["2024-01", 10, 1], ["2024-02", 10, 1], ["2024-03", 99, 9], ["2025-01", 12, 2], ["2025-02", 8, 0]]
        rows = B.year_table(monthly, cols, ["mergers", "tenders"], first="2024")
        self.assertEqual(rows[0]["mergers"], 119)
        self.assertEqual(rows[1]["partial_months"], 2)
        self.assertEqual(rows[1]["mergers_yoy_pct"], 0.0)       # 20 vs the same two months (20)
        self.assertEqual(rows[1]["tenders_yoy_pct"], 0.0)

    def test_sp500_changes(self):
        rows = [{"date": "2020-03-01", "addedTicker": "A", "removedTicker": "B", "reason": "B was acquired by C"},
                {"date": "2021-03-01", "addedTicker": "D", "removedTicker": "", "reason": ""},
                {"date": "2021-04-01", "addedTicker": "E", "removedTicker": "F", "reason": "market cap change"}]
        ys = B.sp500_changes(rows, first="2020")
        self.assertEqual((ys[0]["added"], ys[0]["removed_takeover"]), (1, 1))
        self.assertEqual(ys[1]["added_yoy_pct"], 100.0)

    def test_addition_effect(self):
        st = [["d%02d" % i, 100 + i] for i in range(40)]
        spy = [["d%02d" % i, 100.0] for i in range(40)]
        e = B.addition_effect(st, spy, "d10", before=5, after=20)
        self.assertAlmostEqual(e["run_in_pct"], round(100 * (109 / 104 - 1), 2))
        self.assertIsNone(B.addition_effect(st, spy, "d38"))

    def test_yearly_returns_and_accession(self):
        yr = B.yearly_returns([["2019-12-31", 100], ["2020-06-30", 90], ["2020-12-31", 110], ["2021-12-31", 121]], first="2020")
        self.assertEqual(yr, {"2020": 10.0, "2021": 10.0})
        self.assertEqual(B.accession_of("edgar/data/1385818/0001104659-26-131889.txt"), ("1385818", "0001104659-26-131889"))

    def test_pick_main_doc(self):
        items = [{"name": "0001104659-26-131889.txt"}, {"name": "R1.htm"}, {"name": "tm2629816-2_sctot.htm"}, {"name": "tm_ex99a1a.htm"}]
        self.assertEqual(B.pick_main_doc(items, "SC TO-T"), "tm2629816-2_sctot.htm")
        self.assertEqual(B.pick_main_doc([{"name": "d1_ex99.htm"}, {"name": "d1defm14a.htm"}], "DEFM14A"), "d1defm14a.htm")


if __name__ == "__main__":
    res = unittest.main(exit=False, verbosity=1).result
    n = res.testsRun - len(res.failures) - len(res.errors)
    print("%d tests passed" % n)
    sys.exit(0 if res.wasSuccessful() else 1)
