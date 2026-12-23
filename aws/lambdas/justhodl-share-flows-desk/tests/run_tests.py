"""Tests for justhodl-share-flows-desk: the arithmetic (sf_build) on company facts shaped as the SEC publishes them,
and the handler end to end on an in-memory bucket (cases from the dry runs of ops 7231). Run: python run_tests.py"""
import gzip
import io
import json
import os
import sys
import types
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import sf_build as B  # noqa: E402

TODAY = "2026-12-03"


def o(start, end, val, filed, accn, form="10-Q"):
    return {"start": start, "end": end, "val": val, "filed": filed, "accn": accn, "form": form, "fy": int(end[:4]), "fp": "Q3"}


def flow(fy, ytd, ytd_before, year=2026):
    """A cash-flow line as a calendar-year filer reports it: last full year, this year to September, the same stretch a year before."""
    y = year
    return [o("%d-01-01" % (y - 1), "%d-12-31" % (y - 1), fy, "%d-02-10" % y, "K1", "10-K"),
            o("%d-01-01" % y, "%d-09-30" % y, ytd, "%d-10-30" % y, "Q3"),
            o("%d-01-01" % (y - 1), "%d-09-30" % (y - 1), ytd_before, "%d-10-30" % y, "Q3")]


def shares(now, year_ago, before_quarter=None, restated_from=None, years=None):
    out = [o("2026-07-01", "2026-09-30", now, "2026-10-30", "Q3"), o("2025-07-01", "2025-09-30", year_ago, "2026-10-30", "Q3")]
    if restated_from:                                       # what last year's filing said, on last year's share basis
        out.append(o("2025-07-01", "2025-09-30", restated_from, "2025-10-30", "Q3-2025"))
    if before_quarter:
        out.append(o("2026-04-01", "2026-06-30", before_quarter, "2026-07-30", "Q2"))
    for accn, filed, by_year in years or ():
        out += [o("%d-01-01" % y, "%d-12-31" % y, v, filed, accn, "10-K") for y, v in by_year.items()]
    return out


def facts(name, **tags):
    us = {}
    for tag, rows in tags.items():
        unit = "shares" if tag.startswith("WeightedAverage") else "USD"
        us[tag] = {"units": {unit: rows}}
    return {"cik": 1234567, "entityName": name, "facts": {"us-gaap": us}}


def shrinker():
    return facts("Shrinker Inc",
                 NetCashProvidedByUsedInOperatingActivities=flow(1000e6, 900e6, 700e6),
                 PaymentsForRepurchaseOfCommonStock=flow(400e6, 330e6, 300e6),
                 ShareBasedCompensation=flow(100e6, 90e6, 70e6),
                 ProceedsFromStockOptionsExercised=flow(20e6, 15e6, 10e6),
                 ProceedsFromStockPlans=flow(8e6, 6e6, 6e6),
                 WeightedAverageNumberOfDilutedSharesOutstanding=shares(95e6, 100e6, before_quarter=96e6, restated_from=50e6, years=[
                     ("K1", "2026-02-10", {2025: 98e6, 2024: 104e6, 2023: 110e6}), ("K0", "2025-02-11", {2024: 52e6, 2023: 55e6, 2022: 60e6})]))


class Arithmetic(unittest.TestCase):
    def test_twelve_months_are_the_full_year_plus_the_year_so_far_less_the_same_stretch_before(self):
        c = B.company(shrinker())
        self.assertEqual((c["through"], c["filed"], c["name"]), ("2026-09-30", "2026-10-30", "Shrinker Inc"))
        self.assertEqual((c["buybacks"], c["stock_comp"]), (430e6, 120e6))
        self.assertEqual((c["issuance"], c["issuance_lines"]), (33e6, 2))                   # options exercised 25M + purchase plans 8M
        self.assertEqual((c["dividends"], c["tax_withheld"], c["late"]), (None, None, []))  # not reported: never a zero

    def test_the_share_count_and_its_year_before_come_from_one_filing(self):
        """The year-ago quarter was 50M in last year's filing and 100M in this year's (a 2-for-1 since): the newest
        filing's own comparative is the one on today's share basis."""
        s = B.company(shrinker())["shares"]
        self.assertEqual((s["basis"], s["end"], s["span_days"], s["shares"], s["yoy_pct"], s["one_filing"]), ("diluted", "2026-09-30", 91, 95e6, -5.0, True))
        self.assertEqual(s["qoq_pct"], round(100 * (95 / 96 - 1), 3))
        self.assertEqual(s["cagr3_pct"], round(100 * (((98 / 104) * (104 / 110) * (55 / 60)) ** (1 / 3) - 1), 3))      # the oldest link from the filing that carries both its years
        f = shrinker()
        f["facts"]["us-gaap"]["WeightedAverageNumberOfDilutedSharesOutstanding"]["units"]["shares"] = [
            x for x in f["facts"]["us-gaap"]["WeightedAverageNumberOfDilutedSharesOutstanding"]["units"]["shares"] if not (x["accn"] == "Q3" and x["end"] == "2025-09-30")]
        two = B.share_change(f)
        self.assertEqual((two["yoy_pct"], two["one_filing"]), (90.0, False))               # only last year's filing has it: given, and marked
        self.assertTrue(B.row("X", {"through": "2026-09-30", "shares": two}, TODAY)["data_suspect"])

    def test_the_basic_count_leads_and_the_diluted_count_stands_beside_it(self):
        """ops 7231, real filings: diluted shares count potential shares only in a profit, so a company that swung
        between loss and profit showed a change in its count that no share was issued or bought for."""
        f = facts("Swing Co", NetIncomeLoss=flow(10e6, 9e6, 7e6), WeightedAverageNumberOfSharesOutstandingBasic=shares(200e6, 198e6, before_quarter=100e6),
                  WeightedAverageNumberOfDilutedSharesOutstanding=shares(230e6, 198e6))
        s = B.company(f)["shares"]
        self.assertEqual((s["basis"], s["yoy_pct"], s["diluted_yoy_pct"], s["cagr3_pct"]), ("basic", round(100 * (200 / 198 - 1), 3), round(100 * (230 / 198 - 1), 3), None))
        self.assertIsNone(s["qoq_pct"])                                                    # 100M to 200M in a quarter: two filings on two share bases, not given
        r = B.row("SWNG", B.company(f), TODAY)
        self.assertEqual((r["read"], r["sh_yoy_pct"], r["sh_dil_yoy_pct"], r["sh_basis"]), ("NEUTRAL", 1.01, 16.162, "basic"))
        self.assertEqual(B.company(shrinker())["shares"]["diluted_yoy_pct"], None)          # only the diluted count reported: it leads, nothing stands beside it
        self.assertIsNone(B.company(facts("No Shares", NetIncomeLoss=flow(10e6, 9e6, 7e6)))["shares"])

    def test_a_row_is_a_companys_own_shares(self):
        """ops 7231: a commodity fund trust files a 10-K too - its redemptions read as a 1,050% buyback yield on each of its dozen funds."""
        kinds = {"JPM": "CS", "AMJB": "ETN", "JPM.PC": "PFD", "GOOG": "CS", "GOOGL": "CS", "UVXY": "ETF", "BOIL": "ETF", "ACME.WS": "WARRANT", "ACME": "CS", "TSM": "ADRC"}
        self.assertEqual(B.listed(["JPM", "AMJB", "JPM.PC"], kinds), ["JPM"])
        self.assertEqual(B.listed(["GOOGL", "GOOG"], kinds), ["GOOG", "GOOGL"])
        self.assertEqual(B.listed(["UVXY", "BOIL"], kinds), [])
        self.assertEqual(B.listed(["ACME", "ACME.WS", "ACME.U"], kinds), ["ACME"])          # its unit is not on the list: the listed share is the row
        self.assertEqual(B.listed(["OTCC"], kinds), ["OTCC"])                              # a company none of whose tickers is listed keeps them
        self.assertEqual(B.listed(["F1", "F2", "F3", "F4", "F5"], kinds), [])               # ... unless there are many: a fund trust
        self.assertEqual(B.listed(["TSM"], kinds), ["TSM"])
        self.assertEqual((B.listed(["A", "B"], None), B.listed(["A", "B", "C", "D", "E"], None)), (["A", "B"], []))

    def test_a_filer_without_twelve_months_of_cash_flow_gives_nothing_and_a_stale_line_is_not_reported(self):
        self.assertIsNone(B.company(facts("Empty")))
        self.assertIsNone(B.company({"facts": {"us-gaap": {"NetIncomeLoss": {"units": {"USD": [o("2026-07-01", "2026-09-30", 5.0, "2026-10-30", "Q3")]}}}}}))
        self.assertIsNone(B.company({"facts": {"us-gaap": {"NetIncomeLoss": {"units": {"USD": [dict(o("2025-01-01", "2025-12-31", 5.0, "2026-03-01", "F1"), form="20-F")]}}}}}))
        old_line = [o("2023-01-01", "2023-12-31", 50e6, "2024-02-10", "K-1", "10-K")]
        late_line = [o("2025-01-01", "2025-12-31", 40e6, "2026-02-10", "K1", "10-K")]              # the full year only: the 10-Q does not break it out
        c = B.company(facts("Stopped Co", NetCashProvidedByUsedInOperatingActivities=flow(1000e6, 900e6, 700e6) + [o("2023-01-01", "2023-12-31", 1.0, "2024-02-10", "K-1", "10-K")],
                            PaymentsForRepurchaseOfCommonStock=old_line, PaymentsOfDividends=late_line))
        self.assertEqual((c["buybacks"], c["dividends"], c["late"]), (None, 40e6, ["dividends"]))

    def test_issuance_falls_back_to_the_total_line_only_where_no_part_is_reported(self):
        f = facts("Total Co", NetIncomeLoss=flow(10e6, 9e6, 7e6), ProceedsFromIssuanceOrSaleOfEquity=flow(70e6, 60e6, 20e6))
        self.assertEqual((B.company(f)["issuance"], B.company(f)["issuance_lines"]), (110e6, 1))
        f["facts"]["us-gaap"]["ProceedsFromIssuanceOfCommonStock"] = {"units": {"USD": flow(50e6, 40e6, 10e6)}}
        self.assertEqual(B.company(f)["issuance"], 80e6)                                    # the part, not part plus total

    def test_reads_are_thresholds_on_the_share_count(self):
        self.assertEqual([B.read_of(v) for v in (None, -3.0, -2.99, -1.0, -0.99, 1.99, 2.0, 9.99, 10.0, 79.9, 80.0)],
                         [None, "BUYBACK_HEAVY", "SHRINKING", "SHRINKING", "NEUTRAL", "NEUTRAL", "DILUTING", "DILUTING", "HEAVY_DILUTION", "HEAVY_DILUTION", "EXTREME_DILUTION"])
        self.assertTrue(all(B.read_of(v) in B.READS for v in (-50, -2, 0, 5, 20, 500)))

    def test_a_row_carries_yields_on_the_market_value_and_says_what_is_not_reported(self):
        r = B.row("SHRK", B.company(shrinker()), TODAY, price=100.0, shares_out=100e6, insider={"buyers": 1, "sellers": 0, "bought": 250000.0, "sold": 0})
        self.assertEqual((r["market_cap"], r["price"], r["shares_outstanding"]), (10e9, 100.0, 100000000))                      # the close times shares outstanding
        self.assertEqual((r["read"], r["sh_yoy_pct"], r["buyback_yield_pct"], r["issuance_pct_mcap"], r["buyback_net_yield_pct"], r["sbc_pct_mcap"]), ("BUYBACK_HEAVY", -5.0, 4.3, 0.33, 3.97, 1.2))
        self.assertEqual((r["div_ttm_usd"], r["div_yield_pct"], r["total_shareholder_yield_pct"]), (None, None, 3.97))
        self.assertEqual((r["flags"], r["old"], r["extreme"], r["data_suspect"], r["shares_weighted"]), (["INSIDER_CONVICTION"], False, False, False, 95000000))
        f = shrinker()
        f["facts"]["dei"] = {"EntityCommonStockSharesOutstanding": {"units": {"shares": [{"end": "2026-10-20", "val": 96e6, "filed": "2026-10-30", "accn": "Q3", "form": "10-Q"},
                                                                                                {"end": "2025-10-20", "val": 50e6, "filed": "2025-10-30", "accn": "Q3-2025", "form": "10-Q"}]}}}
        cover = B.row("SHRK", B.company(f), TODAY, price=100.0)                             # no count on the shelf: the cover of the newest filing
        self.assertEqual((cover["shares_outstanding"], cover["market_cap"]), (96000000, 9.6e9))
        bare = B.row("SHRK", B.company(shrinker()), TODAY)                                 # no market value known: dollars stay, yields are not made
        self.assertEqual((bare["buyback_ttm_usd"], bare["buyback_yield_pct"], bare["market_cap"], bare["flags"]), (430e6, None, None, []))
        self.assertTrue(B.row("SHRK", B.company(shrinker()), "2027-06-01")["old"])
        self.assertIsNone(B.row("SHRK", B.company(shrinker()), "2028-02-01"))

    def flagged(self, yoy, buyback, cap=1e9, issued=None, sbc=None, bought=0, sold=0, buyers=0, ocf=None, years=True):
        c = {"name": "x", "through": "2026-09-30", "buybacks": buyback, "issuance": issued, "stock_comp": sbc, "dividends": None, "tax_withheld": None, "late": [], "operating_cash_flow": ocf,
             "shares": {"yoy_pct": yoy, "one_filing": True, "basis": "diluted", "shares": 1e6, "end": "2026-09-30", "cagr3_pct": 30.0 if years else None}}
        return B.row("X", c, TODAY, price=cap / 1e6, shares_out=1e6, insider={"bought": bought, "sold": sold, "buyers": buyers, "sellers": 1 if sold else 0})["flags"]

    def test_flags(self):
        self.assertEqual(self.flagged(0.2, 20e6, sbc=9e6, issued=3e6), ["SBC_WASH"])            # 2% buyback, 60% of it stock pay and stock sold, count flat
        self.assertEqual(self.flagged(0.2, 20e6, sbc=9e6, issued=2e6), [])                      # 55%: not a wash
        self.assertEqual(self.flagged(-2.0, 20e6, sbc=30e6), [])                                # the count is falling: the buyback is real
        self.assertEqual(self.flagged(3.0, 20e6), ["BUYBACK_BLUFF"])                            # buying back while the count rises
        self.assertEqual(self.flagged(3.0, 20e6, sbc=20e6), ["BUYBACK_BLUFF", "SBC_WASH"])
        self.assertEqual(self.flagged(3.0, 9e6), [])                                            # under 1% of the market value: not meaningful
        self.assertEqual(self.flagged(41.4, 36e6, sbc=30e6), [])                                # ops 7231: a merger paid in stock (OMC +41%) is neither a bluff nor a wash
        self.assertEqual(self.flagged(9.9, 36e6), ["BUYBACK_BLUFF"])
        self.assertEqual(self.flagged(-0.6, 15e6, sold=2.5e6, bought=0.4e6), ["MGMT_SELLING_INTO_BUYBACK"])
        self.assertEqual(self.flagged(-0.6, 15e6, sold=2.3e6, bought=0.4e6), [])                # net 1.9M
        self.assertEqual(self.flagged(-1.5, None, bought=100000.0), ["INSIDER_CONVICTION"])
        self.assertEqual(self.flagged(-1.5, None, bought=5000.0, buyers=2), ["INSIDER_CONVICTION"])
        self.assertEqual(self.flagged(0.0, None, bought=900000.0), [])                          # buying, but the count is not shrinking
        self.assertEqual(self.flagged(-0.6, 100e9, cap=5e12, sold=52.7e6), [])                   # ops 7231: Apple's insiders' planned sales, 0.001% of its value
        self.assertEqual(self.flagged(-0.6, 100e9, cap=5e12, sold=1.2e9), ["MGMT_SELLING_INTO_BUYBACK"])
        self.assertEqual(self.flagged(150.0, None, issued=300e6, ocf=-40e6), ["DEATH_SPIRAL"])   # printing shares to cover the burn
        self.assertEqual(self.flagged(150.0, None, issued=300e6, ocf=25e6), [])                  # a listing or a merger: the business pays its way
        self.assertEqual(self.flagged(150.0, None, issued=300e6), [])                            # cash from operations not reported: not claimed
        self.assertEqual(self.flagged(150.0, None, issued=300e6, ocf=-40e6, years=False), [])    # formed or listed this year: no three years behind it
        self.assertEqual(self.flagged(150.0, None, issued=100e6, ocf=-40e6), [])

    def rows(self):
        def co(t, yoy, bb, cap, **kw):
            c = {"name": t + " Corp", "through": kw.pop("through", "2026-09-30"), "buybacks": bb, "issuance": kw.pop("issued", None), "stock_comp": kw.pop("sbc", None),
                 "dividends": kw.pop("div", None), "tax_withheld": None, "late": [], "operating_cash_flow": kw.pop("ocf", None),
                 "shares": None if yoy is None else {"yoy_pct": yoy, "one_filing": kw.pop("one_filing", True), "basis": "diluted", "shares": 1e6, "end": "2026-09-30", "cagr3_pct": kw.pop("cagr", None)}}
            r = B.row(t, c, TODAY, price=cap / 1e6, shares_out=1e6, insider=kw.pop("insider", None))
            r["first_of_filer"] = kw.pop("first", True)
            return r
        return [co("BIG", -4.0, 900e6, 20e9, div=100e6), co("MID", -1.2, 30e6, 1e9), co("TINY", -9.0, 5e6, 50e6), co("WASH", 0.1, 40e6, 2e9, sbc=30e6),
                co("DILU", 6.0, None, 3e9, issued=200e6), co("SPIR", 240.0, None, 40e6, issued=30e6, ocf=-5e6, cagr=50.0), co("OLDY", -8.0, 500e6, 5e9, through="2026-03-31"),
                co("TWIN", -4.0, 900e6, 20e9, div=100e6, first=False), co("SUSP", 55.0, None, 4e9, one_filing=False), co("NOSH", None, 12e6, 1e9),
                co("SELL", -0.2, 60e6, 3e9, insider={"bought": 0, "sold": 4e6, "buyers": 0, "sellers": 3}), co("CONV", -2.0, None, 600e6, insider={"bought": 3e5, "sold": 0, "buyers": 1, "sellers": 0})]

    def test_boards_are_sorted_keep_their_meaning_and_leave_out_the_old_and_the_small(self):
        b = B.boards(self.rows())
        self.assertEqual([r["ticker"] for r in b["top_buybacks"]], ["BIG", "TWIN", "MID", "SELL", "WASH", "NOSH"])                # by yield (a tie by ticker); TINY under the size floor, OLDY old
        self.assertEqual([r["ticker"] for r in b["largest_buybacks_usd"]][:3], ["BIG", "TWIN", "SELL"])
        self.assertEqual([r["ticker"] for r in b["shrinking_fastest"]], ["BIG", "TWIN", "CONV", "MID"])
        self.assertEqual([r["ticker"] for r in b["top_diluters"]], ["DILU"])                                                    # SUSP stands on two filings: not ranked
        self.assertEqual([r["ticker"] for r in b["extreme_diluters"]], ["SPIR"])
        more = self.rows() + [dict(self.rows()[5], ticker="HUGE", market_cap=9e9, sh_yoy_pct=95.0)]
        self.assertEqual([r["ticker"] for r in B.boards(more)["extreme_diluters"]], ["HUGE", "SPIR"])            # the largest company first, not the largest multiple
        self.assertEqual([r["ticker"] for r in b["sbc_washers"]], ["WASH"])
        self.assertEqual([r["ticker"] for r in b["mgmt_selling_into_buyback"]], ["SELL"])
        self.assertEqual([r["ticker"] for r in b["insider_conviction"]], ["CONV"])
        self.assertTrue(all(len(v) <= B.BOARD for v in b.values()))

    def test_the_headline_counts_a_company_once_and_the_table_carries_every_row(self):
        rows = self.rows()
        h = B.headline(rows)
        self.assertEqual((h["companies"], h["old"], h["with_share_count"]), (11, 1, 10))
        self.assertEqual(h["buybacks_ttm_usd"], 900e6 + 30e6 + 5e6 + 40e6 + 12e6 + 60e6)          # TWIN is BIG's second ticker; OLDY is old
        self.assertEqual((h["reads"]["BUYBACK_HEAVY"], h["reads"]["EXTREME_DILUTION"], h["flags"]["SBC_WASH"], h["flags"]["DEATH_SPIRAL"]), (3, 1, 1, 1))
        t = B.table(rows)
        self.assertEqual((t["cols"], len(t["rows"]), t["rows"][0][0]), (list(B.COLS), 12, "BIG"))
        self.assertTrue(all(len(r) == len(B.COLS) for r in t["rows"]))


def gz(value):
    return gzip.compress(json.dumps(value).encode())


class Bucket:
    def __init__(self, objects):
        self.objects, self.writes = dict(objects), []

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[Key] = Body
        self.writes.append(Key)

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "Size": len(v)} for k, v in sorted(self.objects.items()) if k.startswith(Prefix)]}


def bucket(broken=()):
    grower = facts("Grower Corp", NetCashProvidedByUsedInOperatingActivities=flow(-50e6, -40e6, -30e6), ProceedsFromIssuanceOfCommonStock=flow(300e6, 250e6, 100e6),
                   WeightedAverageNumberOfSharesOutstandingBasic=shares(30e6, 10e6), WeightedAverageNumberOfDilutedSharesOutstanding=shares(30e6, 10e6))
    trust = facts("Commodity Trust II", NetCashProvidedByUsedInOperatingActivities=flow(1e6, 1e6, 1e6), PaymentsForRepurchaseOfCommonStock=flow(19e9, 15e9, 14e9))
    objects = {
        "data/xbrl-fundamentals-index.json": json.dumps({"tickers": {"SHRK": {"cik": 1111}, "SHRK-B": {"cik": 1111}, "GROW": {"cik": 2222}, "GONE": {"cik": 3333}, "NONE": {"cik": 4444}, "UVXY": {"cik": 5555}, "BOIL": {"cik": 5555}}}).encode(),
        "data/xbrl-raw/CIK0000001111.json": json.dumps(shrinker()).encode(),
        "data/xbrl-raw/CIK0000002222.json": json.dumps(grower).encode(),
        "data/xbrl-raw/CIK0000004444.json": json.dumps(facts("Nothing Co")).encode(),
        "data/xbrl-raw/CIK0000005555.json": json.dumps(trust).encode(),
        "data/warm/massive-standin/tickers-stocks-active/latest.json.gz": gz({"results": [{"ticker": "SHRK", "type": "CS"}, {"ticker": "SHRK.B", "type": "CS"}, {"ticker": "GROW", "type": "CS"},
                                                                                           {"ticker": "UVXY", "type": "ETF"}, {"ticker": "BOIL", "type": "ETF"}]}),
        "data/warm/polygon-full/grouped/2026/2026-12-02.json.gz": gz({"results": [{"T": "SHRK", "c": 100.0}, {"T": "SHRK.B", "c": 101.0}, {"T": "GROW", "c": 12.5}]}),
        "data/warm/polygon-full/grouped/2026/2026-12-03.json.gz": gz({"results": [{"T": "SHRK", "c": 1.0}]}),          # today's file, still filling: not a whole session
        "data/warm/polygon-full/grouped/2026/2026-12-01.json.gz": gz({"results": [{"T": "SHRK", "c": 90.0}, {"T": "SHRK.B", "c": 91.0}, {"T": "GROW", "c": 12.0}]}),
        "data/warm/massive-standin/_index/reference-state.json.gz": gz({"shares": {"SHRK": {"w": 100e6}, "SHRK.B": {"w": 100e6}, "GROW": {"w": 80e6}}}),
        "data/ownership-feed.json": json.dumps({"generated_at": "2026-12-02T21:37:12+00:00", "window": {"since": "2026-11-02", "days": 30}}).encode(),
        "data/ownership-feed/stocks.json": json.dumps({"generated_at": "2026-12-02T21:37:12+00:00", "since": "2026-11-02", "columns": ["t", "company", "buyers", "sellers", "bought", "sold", "net"],
                                                       "rows": [["SHRK", "Shrinker", 2, 0, 400000.0, 0, 400000.0], ["QUIET", "Quiet", 0, 0, 0, 0, 0]]}).encode(),
    }
    for key in broken:
        objects[key] = b"{not json"
    return Bucket(objects)


def engine(db, min_rows=1):
    fake = types.ModuleType("boto3")
    fake.client = lambda *a, **k: db
    cfg = types.ModuleType("botocore.config")
    cfg.Config = lambda **k: None
    saved = {k: sys.modules.get(k) for k in ("boto3", "botocore", "botocore.config", "lambda_function")}
    sys.modules.update({"boto3": fake, "botocore": types.ModuleType("botocore"), "botocore.config": cfg})
    sys.modules.pop("lambda_function", None)
    try:
        import lambda_function as L
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    L.print = lambda *a, **k: None
    L.MIN_ROWS = min_rows
    L.MIN_CLOSES = 2
    return L


class Handler(unittest.TestCase):
    def test_a_dry_run_works_everything_out_and_writes_nothing(self):
        db = bucket()
        out = engine(db).lambda_handler({"dry_run": True}, None)
        self.assertEqual(db.writes, [])
        self.assertEqual((out["ok"], out["dry_run"], out["rows"], out["price_day"], out["missing"]), (True, True, 3, "2026-12-02", []))
        self.assertEqual(out["filers"], {"filers": 4, "read": 4, "unreadable": 0, "no_twelve_months": 1, "not_a_companys_shares": 1, "too_old": 0, "left": 0})     # GONE has no copy kept; the trust's funds are no rows
        one = engine(bucket()).lambda_handler({"dry_run": True, "tickers": ["grow"]}, None)
        self.assertEqual([r["ticker"] for r in one["shown"]], ["GROW"])

    def test_a_run_publishes_the_table_then_the_desk_keyed_by_ticker(self):
        db = bucket()
        out = engine(db).lambda_handler({}, None)
        self.assertEqual((out["ok"], db.writes), (True, ["data/share-flows-desk/table.json", "data/share-flows-desk.json"]))
        desk, table = json.loads(db.objects["data/share-flows-desk.json"]), json.loads(db.objects["data/share-flows-desk/table.json"])
        rows = {r[0]: dict(zip(table["cols"], r)) for r in table["rows"]}
        self.assertEqual(sorted(rows), ["GROW", "SHRK", "SHRK.B"])                         # a share class is written with a dot, as the price files write it
        shrk, grow = rows["SHRK"], rows["GROW"]
        self.assertEqual((shrk["read"], shrk["price"], shrk["market_cap"], shrk["shares_outstanding"], shrk["insider_buy_usd"], shrk["insider_n_buyers"]),
                         ("BUYBACK_HEAVY", 100.0, 10e9, 100000000, 400000.0, 2))
        self.assertEqual((shrk["flags"], rows["SHRK.B"]["insider_buy_usd"], rows["SHRK.B"]["market_cap"], rows["SHRK.B"]["price"]), (["INSIDER_CONVICTION"], None, 10.1e9, 101.0))
        self.assertEqual((grow["read"], grow["sh_yoy_pct"], grow["issuance_ttm_usd"], grow["issuance_pct_mcap"], grow["flags"]), ("EXTREME_DILUTION", 200.0, 450e6, 45.0, []))          # no three years of filings behind it: not called a spiral
        self.assertEqual((desk["contract"], desk["price_day"], desk["table"]["rows"], desk["table"]["key"]), ("share-flows-desk.v1", "2026-12-02", 3, "data/share-flows-desk/table.json"))
        self.assertEqual((desk["headline"]["companies"], desk["headline"]["buybacks_ttm_usd"], desk["headline"]["reads"]["EXTREME_DILUTION"]), (3, 430e6, 1))     # the filer's two tickers: its buyback once
        self.assertEqual(desk["insider_window"], {"since": "2026-11-02", "days": 30, "as_of": "2026-12-02T21:37:12+00:00"})
        self.assertEqual([r["ticker"] for r in desk["boards"]["extreme_diluters"]], ["GROW"])
        self.assertEqual((desk["calls_eligible"], desk["sizing_eligible"], desk["forecast_qualified"], len(desk["notes"])), (False, False, False, 8))
        both = db.objects["data/share-flows-desk.json"].decode() + db.objects["data/share-flows-desk/table.json"].decode()
        self.assertTrue(all(x not in both for x in ("1111", "2222", "cik", "CIK", "accn")), "no filer number or filing number is copied")

    def test_too_few_companies_or_copies_that_cannot_be_read_publish_nothing(self):
        db = bucket()
        out = engine(db, min_rows=2000).lambda_handler({}, None)
        self.assertEqual((out["ok"], db.writes, "not_written" in out), (False, [], True))
        db = bucket(broken=("data/xbrl-raw/CIK0000002222.json",))
        out = engine(db).lambda_handler({}, None)
        self.assertEqual((out["ok"], db.writes, out["filers"]["unreadable"]), (False, [], 1))
        db = bucket()
        engine(db).lambda_handler({}, None)
        db.writes.clear()
        desk = json.loads(db.objects["data/share-flows-desk.json"])
        desk["table"]["rows"] = 40                                                          # the run before had 40: 3 now is a collapse
        db.objects["data/share-flows-desk.json"] = json.dumps(desk).encode()
        self.assertEqual((engine(db).lambda_handler({}, None)["ok"], db.writes), (False, []))

    def test_without_the_market_documents_the_desk_still_says_what_the_filings_say(self):
        db = bucket()
        for key in ("data/ownership-feed/stocks.json", "data/warm/massive-standin/_index/reference-state.json.gz", "data/warm/massive-standin/tickers-stocks-active/latest.json.gz",
                    "data/warm/polygon-full/grouped/2026/2026-12-02.json.gz", "data/warm/polygon-full/grouped/2026/2026-12-01.json.gz"):
            del db.objects[key]
        out = engine(db).lambda_handler({"dry_run": True, "tickers": ["SHRK"]}, None)
        self.assertEqual(len(out["missing"]), 4)
        r = out["shown"][0]
        self.assertEqual((r["buyback_ttm_usd"], r["sh_yoy_pct"], r["read"], r["market_cap"], r["buyback_yield_pct"], r["flags"]), (430e6, -5.0, "BUYBACK_HEAVY", None, None, []))



class ContradictingFilings(unittest.TestCase):
    """Wrong signs and sizes in a filer's own tags (JBTM, DJT, CCI, BANC on 2026-12-23)."""

    def per(self, fy, nine, now):
        return {("2025-01-01", "2025-12-31"): (fy, "2026-02-20", "10-K"), ("2025-01-01", "2025-09-30"): (nine, "2026-11-04", "10-Q"), ("2026-01-01", "2026-09-30"): (now, "2026-11-04", "10-Q")}

    def test_a_year_smaller_than_its_own_nine_months_is_a_clash(self):
        self.assertTrue(B.twelve_months(self.per(0.0, 1395e6, 0.0))[3])
        self.assertTrue(B.twelve_months(self.per(-2497.8e6, 2498e6, 0.0))[3])
        self.assertFalse(B.twelve_months(self.per(100e6, 104e6, 90e6))[3])                          # a small reclassification is not
        self.assertEqual(B.twelve_months(self.per(200e6, 150e6, 90e6)), (140e6, "2026-09-30", "2026-11-04", False))

    def facts(self, tag, fy, nine, now):
        rows = [{"start": a, "end": b, "val": v[0], "filed": v[1], "accn": v[1], "form": v[2]} for (a, b), v in self.per(fy, nine, now).items()]
        cash = [{"start": a, "end": b, "val": 1e9, "filed": v[1], "accn": v[1], "form": v[2]} for (a, b), v in self.per(1, 1, 1).items()]
        return {"entityName": "x", "facts": {"us-gaap": {tag: {"units": {"USD": rows}}, "NetCashProvidedByUsedInOperatingActivities": {"units": {"USD": cash}}}}}

    def test_a_dividend_with_a_minus_sign_is_still_a_dividend(self):
        c = B.company(self.facts("PaymentsOfDividendsCommonStock", -2080e6, 1615e6, 1384e6))
        self.assertEqual((c["dividends"], c["suspect"]), (1849e6, []))

    def test_stock_sold_with_a_minus_sign_has_no_figure_and_no_yield(self):
        c = B.company(self.facts("ProceedsFromIssuanceOfCommonStock", -2497.8e6, 2498e6, 0.0))
        self.assertEqual((c["issuance"], c["suspect"]), (None, ["issuance"]))
        r = B.row("JBTM", dict(c, buybacks=120e6), "2026-12-23", price=100.0, shares_out=50e6)
        self.assertEqual((r["issuance_ttm_usd"], r["buyback_net_yield_pct"], r["total_shareholder_yield_pct"], r["cash_suspect"]), (None, None, None, ["issuance"]))
        self.assertEqual(r["buyback_yield_pct"], 2.4)


if __name__ == "__main__":
    unittest.main(verbosity=1)
