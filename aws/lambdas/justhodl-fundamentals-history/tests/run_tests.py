#!/usr/bin/env python3
"""Tests of justhodl-fundamentals-history: the builder on a filer made up filing by filing (so every rule is seen
alone), on real company-facts documents cut down by ops 7331 (tests/fixtures/company-facts.json.gz: the tags the
engine reads, no registration number, no filing number), and the engine's run against a bucket in memory."""
from datetime import date, timedelta
from pathlib import Path
import gzip
import json
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
sys.path.insert(0, str(HERE.parents[2] / "shared"))               # aws/shared: the engine's zip carries it
import fh_build as B  # noqa: E402
import sec_statement_rows as R  # noqa: E402
import sec_statements as S  # noqa: E402

FIXTURE = HERE / "fixtures" / "company-facts.json.gz"


def day(text):
    return date.fromisoformat(text)


class Filer(object):
    """A made-up company's facts, written the way filings write them: each 10-Q gives the quarter and the year so
    far (cash flow: only the year so far), each 10-K the year and the two before it."""

    def __init__(self, year_end=(12, 31), name="Made Up Corp"):
        self.rows, self.year_end, self.name = {}, year_end, name

    def add(self, tag, unit, start, end, val, filed, form, fy=None, fp=None, family="us-gaap"):
        row = {"end": end, "val": val, "filed": filed, "form": form, "fy": fy, "fp": fp, "accn": "0000000000-00-000000"}
        if start:
            row["start"] = start
        self.rows.setdefault((family, tag, unit), []).append(row)

    def facts(self):
        out = {"cik": 1, "entityName": self.name, "facts": {"us-gaap": {}, "dei": {}}}
        for (family, tag, unit), rows in self.rows.items():
            out["facts"][family].setdefault(tag, {"units": {}})["units"][unit] = rows
        return out

    # a plain calendar-year company -------------------------------------------------------------------------
    def bounds(self, fy):
        m, d = self.year_end
        end = date(fy, m, d)
        start = date(fy - 1, m, d) + timedelta(days=1)
        return start, end

    def quarter_days(self, fy):
        start, end = self.bounds(fy)
        ends = []
        for k in (1, 2, 3):
            month = (start.month - 1 + 3 * k) % 12 + 1
            year = start.year + (start.month - 1 + 3 * k) // 12
            ends.append(date(year, month, 1) - timedelta(days=1))
        return start, ends + [end]

    def file_year(self, fy, values, filed, tag_of=None, comparatives=(), fy_label=None):
        """values {line: {"q": [q1..q4]}} for flows, {"b": [b1..b4]} for balance days.  Files three 10-Qs and a 10-K."""
        tag_of = tag_of or {}
        start, ends = self.quarter_days(fy)
        label = fy_label if fy_label is not None else fy
        for k in (1, 2, 3):
            q_filed = (ends[k - 1] + timedelta(days=30)).isoformat()
            q_start = start if k == 1 else ends[k - 2] + timedelta(days=1)
            for line, v in values.items():
                tag, unit, kind = tag_of.get(line, TAGS[line])
                if "b" in v:
                    self.add(tag, unit, None, ends[k - 1].isoformat(), v["b"][k - 1], q_filed, "10-Q", label, "Q%d" % k)
                    continue
                so_far = sum(v["q"][:k]) if kind != "average" else sum(v["q"][:k]) / float(k)
                if kind != "cash":
                    self.add(tag, unit, q_start.isoformat(), ends[k - 1].isoformat(), v["q"][k - 1], q_filed, "10-Q", label, "Q%d" % k)
                if k > 1 or kind == "cash":
                    self.add(tag, unit, start.isoformat(), ends[k - 1].isoformat(), so_far, q_filed, "10-Q", label, "Q%d" % k)
        for line, v in values.items():
            tag, unit, kind = tag_of.get(line, TAGS[line])
            if "b" in v:
                self.add(tag, unit, None, ends[3].isoformat(), v["b"][3], filed, "10-K", label, "FY")
            else:
                whole = sum(v["q"]) if kind != "average" else sum(v["q"]) / 4.0
                self.add(tag, unit, start.isoformat(), ends[3].isoformat(), whole, filed, "10-K", label, "FY")
        for old_fy, old_values in comparatives:                    # the years before, as this 10-K states them again
            o_start, o_ends = self.quarter_days(old_fy)
            for line, v in old_values.items():
                tag, unit, kind = tag_of.get(line, TAGS[line])
                if "b" in v:
                    self.add(tag, unit, None, o_ends[3].isoformat(), v["b"][3], filed, "10-K", label, "FY")
                else:
                    whole = sum(v["q"]) if kind != "average" else sum(v["q"]) / 4.0
                    self.add(tag, unit, o_start.isoformat(), o_ends[3].isoformat(), whole, filed, "10-K", label, "FY")


TAGS = {
    "revenue": ("RevenueFromContractWithCustomerExcludingAssessedTax", "USD", "flow"),
    "net_income": ("NetIncomeLoss", "USD", "flow"),
    "cost": ("CostOfRevenue", "USD", "flow"),
    "ocf": ("NetCashProvidedByUsedInOperatingActivities", "USD", "cash"),
    "capex": ("PaymentsToAcquirePropertyPlantAndEquipment", "USD", "cash"),
    "eps": ("EarningsPerShareDiluted", "USD/shares", "flow"),
    "shares": ("WeightedAverageNumberOfDilutedSharesOutstanding", "shares", "average"),
    "assets": ("Assets", "USD", "stock"),
    "equity": ("StockholdersEquity", "USD", "stock"),
    "debt_long": ("LongTermDebtNoncurrent", "USD", "stock"),
    "debt_current": ("LongTermDebtCurrent", "USD", "stock"),
}


def plain(fy, scale=1.0, shares=100.0):
    """One year of a growing company: revenue 100, 110, 120, 130 times `scale`; a tenth of it is profit."""
    rev = [100.0 * scale, 110.0 * scale, 120.0 * scale, 130.0 * scale]
    return {"revenue": {"q": rev}, "cost": {"q": [0.6 * r for r in rev]}, "net_income": {"q": [0.1 * r for r in rev]},
            "ocf": {"q": [0.15 * r for r in rev]}, "capex": {"q": [0.05 * r for r in rev]},
            "eps": {"q": [0.1 * r / shares for r in rev]}, "shares": {"q": [shares] * 4},
            "assets": {"b": [1000.0 * scale + 10 * k for k in range(4)]}, "equity": {"b": [400.0 * scale + 10 * k for k in range(4)]},
            "debt_long": {"b": [200.0 * scale] * 4}, "debt_current": {"b": [20.0 * scale] * 4}}


def company(first=2019, last=2025, **kw):
    f = Filer(**kw)
    for n, fy in enumerate(range(first, last + 1)):
        values = plain(fy, 1.0 + 0.1 * n)
        m, d = f.year_end
        filed = (date(fy, m, d) + timedelta(days=45)).isoformat()
        comps = [(fy - j, plain(fy - j, 1.0 + 0.1 * (n - j))) for j in (1, 2) if n - j >= 0 or n == 0 and j <= 2]
        if n == 0:
            comps = [(fy - 1, plain(fy - 1, 0.9)), (fy - 2, plain(fy - 2, 0.8))]
        f.file_year(fy, values, filed, comparatives=comps)
    return f


def cell(doc, line, axis, **where):
    places = doc["years"] if axis == "y" else doc["quarters"]
    i = next(n for n, p in enumerate(places) if all(p[k] == v for k, v in where.items()))
    return doc["items"][line][axis][i]


class Calendar(unittest.TestCase):
    def test_years_a_10k_was_filed_for_and_the_comparatives_before_them(self):
        doc, why = B.build(company().facts(), "MADE", "2026-12-07T00:00:00+00:00")
        self.assertIsNone(why)
        self.assertEqual([y["fy"] for y in doc["years"]], list(range(2017, 2026)))
        self.assertEqual(doc["years"][-1]["end"], "2025-12-31")
        self.assertEqual(doc["years"][-1]["filed"], "2026-02-14")
        self.assertEqual(doc["years"][0]["filed"], "2020-02-14")            # 2017 is known only from the first 10-K
        self.assertEqual(doc["depth"]["years"], 9)

    def test_quarters_and_the_fourth_one_worked_out(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        q = [(x["fy"], x["q"]) for x in doc["quarters"]]
        self.assertEqual(q[:4], [(2019, 1), (2019, 2), (2019, 3), (2019, 4)])
        self.assertEqual(cell(doc, "revenue", "q", fy=2019, q=1), [100, "2019-04-30"])
        self.assertEqual(cell(doc, "revenue", "q", fy=2019, q=4), [130, "2020-02-14"])
        place = next(n for n, x in enumerate(doc["quarters"]) if (x["fy"], x["q"]) == (2019, 4))
        self.assertIn(place, doc["items"]["revenue"]["qd"])                 # worked out: the year less nine months
        self.assertNotIn(place - 1, doc["items"]["revenue"]["qd"])          # the third quarter was filed

    def test_cash_flow_is_filed_only_for_the_year_so_far(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        got = [cell(doc, "operating_cash_flow", "q", fy=2020, q=k)[0] for k in (1, 2, 3, 4)]
        self.assertEqual([round(v, 6) for v in got], [16.5, 18.15, 19.8, 21.45])
        first = next(n for n, x in enumerate(doc["quarters"]) if (x["fy"], x["q"]) == (2020, 1))
        self.assertEqual([p - first for p in doc["items"]["operating_cash_flow"]["qd"] if first <= p < first + 4], [1, 2, 3])

    def test_a_year_named_for_the_calendar_year_before_it_ends_in(self):
        f = Filer(year_end=(1, 31), name="Retailer")
        for n, fy_end in enumerate(range(2022, 2027)):                      # the year ending January 2026 is the company's fiscal 2025
            f.file_year(fy_end, plain(fy_end, 1.0 + 0.1 * n), date(fy_end, 3, 15).isoformat(), fy_label=fy_end - 1)
        doc, _ = B.build(f.facts(), "SHOP", "s")
        self.assertEqual([y["fy"] for y in doc["years"]], [2021, 2022, 2023, 2024, 2025])
        self.assertEqual(doc["years"][-1]["end"], "2026-01-31")
        self.assertEqual(doc["fiscal_year_ends"], "01-31")

    def test_the_year_still_running_gives_its_quarters(self):
        f = company()
        start, ends = f.quarter_days(2026)
        v = plain(2026, 1.7)
        for k in (1, 2, 3):
            filed = (ends[k - 1] + timedelta(days=30)).isoformat()
            q_start = start if k == 1 else ends[k - 2] + timedelta(days=1)
            f.add(TAGS["revenue"][0], "USD", q_start.isoformat(), ends[k - 1].isoformat(), v["revenue"]["q"][k - 1], filed, "10-Q", 2026, "Q%d" % k)
            f.add(TAGS["ocf"][0], "USD", start.isoformat(), ends[k - 1].isoformat(), sum(v["ocf"]["q"][:k]), filed, "10-Q", 2026, "Q%d" % k)
            f.add(TAGS["assets"][0], "USD", None, ends[k - 1].isoformat(), v["assets"]["b"][k - 1], filed, "10-Q", 2026, "Q%d" % k)
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual([(x["fy"], x["q"]) for x in doc["quarters"]][-3:], [(2026, 1), (2026, 2), (2026, 3)])
        self.assertEqual(cell(doc, "revenue", "q", fy=2026, q=3)[0], 204)
        self.assertAlmostEqual(cell(doc, "operating_cash_flow", "q", fy=2026, q=3)[0], 0.15 * 204, places=6)
        self.assertEqual(doc["years"][-1]["fy"], 2025)                      # no 10-K for 2026 yet: no year
        self.assertEqual(doc["depth"]["last_end"], "2026-09-30")

    def test_a_filer_of_other_forms_gives_nothing(self):
        f = Filer()
        f.add(TAGS["revenue"][0], "USD", "2025-01-01", "2025-12-31", 5.0, "2026-03-01", "20-F", 2025, "FY")
        doc, why = B.build(f.facts(), "FORN", "s")
        self.assertIsNone(doc)
        self.assertIn("10-K", why)
        self.assertEqual(B.build({}, "NONE", "s")[0], None)
        self.assertEqual(B.build(None, "NONE", "s")[0], None)


class Restated(unittest.TestCase):
    def test_a_later_filing_changes_a_year(self):
        f = company()
        s, e = f.bounds(2023)
        f.add(TAGS["revenue"][0], "USD", s.isoformat(), e.isoformat(), 600.0, "2026-02-14", "10-K", 2025, "FY")      # filed 644 first
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(cell(doc, "revenue", "y", fy=2023), [644, "2024-02-14", 600, "2026-02-14"])
        self.assertEqual(cell(doc, "revenue", "y", fy=2022), [598, "2023-02-14"])
        self.assertEqual(B.column(doc, "revenue", "y", "first")[-3], 644)
        self.assertEqual(B.column(doc, "revenue", "y")[-3], 600)
        self.assertGreaterEqual(doc["depth"]["restated"], 1)

    def test_the_fourth_quarter_follows_what_was_known_each_day(self):
        f = company()
        s, e = f.bounds(2023)
        f.add(TAGS["revenue"][0], "USD", s.isoformat(), e.isoformat(), 600.0, "2026-02-14", "10-K", 2025, "FY")
        doc, _ = B.build(f.facts(), "MADE", "s")
        # the year was 644 and nine months 462 when the 10-K came: 182; the year restated to 600: 138
        self.assertEqual(cell(doc, "revenue", "q", fy=2023, q=4), [182, "2024-02-14", 138, "2026-02-14"])

    def test_a_value_changed_and_changed_back_is_not_restated(self):
        f = company()
        s, e = f.bounds(2023)
        f.add(TAGS["revenue"][0], "USD", s.isoformat(), e.isoformat(), 600.0, "2025-02-14", "10-K", 2024, "FY")      # the next 10-K states 644 again
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(cell(doc, "revenue", "y", fy=2023), [644, "2024-02-14"])

    def test_a_tag_that_changes_over_the_years_is_stitched(self):
        f = Filer()
        old = dict(TAGS, revenue=("SalesRevenueNet", "USD", "flow"))
        for n, fy in enumerate(range(2015, 2021)):
            f.file_year(fy, plain(fy, 1.0 + 0.1 * n), date(fy + 1, 2, 14).isoformat(), tag_of=old if fy < 2018 else None)
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(doc["items"]["revenue"]["tags"], [[2015, "SalesRevenueNet"], [2018, "RevenueFromContractWithCustomerExcludingAssessedTax"]])
        self.assertTrue(all(c is not None for c in doc["items"]["revenue"]["y"]))
        self.assertEqual(cell(doc, "revenue", "q", fy=2016, q=4)[0], 143)

    def test_the_largest_revenue_tag_is_the_total_and_a_bank_adds_two(self):
        f = Filer()
        f.file_year(2024, plain(2024), "2025-02-14")
        s, e = f.bounds(2024)
        f.add("Revenues", "USD", s.isoformat(), e.isoformat(), 500.0, "2025-02-14", "10-K", 2024, "FY")              # 460 under the contract tag is a part
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(cell(doc, "revenue", "y", fy=2024)[0], 500)
        bank = Filer(name="Bank")
        bank.add("NetIncomeLoss", "USD", "2024-01-01", "2024-12-31", 30.0, "2025-02-20", "10-K", 2024, "FY")
        bank.add("InterestAndDividendIncomeOperating", "USD", "2024-01-01", "2024-12-31", 200.0, "2025-02-20", "10-K", 2024, "FY")
        bank.add("NoninterestIncome", "USD", "2024-01-01", "2024-12-31", 50.0, "2025-02-20", "10-K", 2024, "FY")
        bank.add("RevenuesNetOfInterestExpense", "USD", "2024-01-01", "2024-12-31", 120.0, "2025-02-20", "10-K", 2024, "FY")
        doc, _ = B.build(bank.facts(), "BANK", "s")
        self.assertEqual(cell(doc, "revenue", "y", fy=2024)[0], 250)
        self.assertEqual(doc["items"]["revenue"]["tags"], [[2024, "InterestAndDividendIncomeOperating + NoninterestIncome"]])


class Splits(unittest.TestCase):
    def split_company(self):
        """Two new shares for one in June 2023: every filing from the second quarter's 10-Q on states shares and
        per-share figures on the new shares, also for the periods it repeats."""
        f = Filer()
        for n, fy in enumerate(range(2020, 2026)):
            new = fy >= 2024
            values = plain(fy, 1.0 + 0.1 * n, shares=200.0 if new else 100.0)
            if fy == 2023:                                        # Q1 on the old shares; Q2, Q3 and the 10-K on the new
                values["shares"]["q"] = [100.0, 200.0, 200.0, 200.0]
                values["eps"]["q"] = [values["eps"]["q"][0]] + [x / 2 for x in values["eps"]["q"][1:]]
            comps = []
            if fy in (2023, 2024):                                # the 10-K repeats two years before it, on the new shares
                comps = [(fy - j, plain(fy - j, 1.0 + 0.1 * (n - j), shares=200.0)) for j in (1, 2)]
                comps = [(y, {k: v for k, v in vals.items() if k in ("eps", "shares")}) for y, vals in comps]
            f.file_year(fy, values, date(fy + 1, 2, 14).isoformat(), comparatives=comps)
        s, e = f.bounds(2023)                                     # 2023's own 10-K: the whole year on the new shares
        return f

    def test_a_split_is_dated_between_two_filings(self):
        doc, _ = B.build(self.split_company().facts(), "MADE", "s")
        self.assertEqual(len(doc["splits"]), 1)
        self.assertEqual(doc["splits"][0]["ratio"], 2.0)
        self.assertGreaterEqual(doc["splits"][0]["periods"], 2)
        self.assertGreaterEqual(doc["splits"][0]["backed_by_eps"], 1)
        self.assertLessEqual(doc["splits"][0]["by"], "2024-02-14")
        self.assertGreaterEqual(doc["splits"][0]["after"], "2023-02-14")

    def test_every_year_on_todays_shares(self):
        doc, _ = B.build(self.split_company().facts(), "MADE", "s")
        row = doc["items"]["shares_diluted"]
        self.assertEqual(row["y"][0][0], 100)                                # 2020 as filed: before the split, never stated again
        self.assertEqual(len(row["y"][0]), 2)
        self.assertEqual(row["ya"][0], 200)                                  # ... and on today's shares
        self.assertEqual(row["ya"][-1], 200)
        eps = doc["items"]["eps_diluted"]
        self.assertAlmostEqual(eps["ya"][0], eps["y"][0][0] / 2, places=6)
        self.assertAlmostEqual(eps["ya"][-1], eps["y"][-1][0], places=6)
        self.assertEqual(B.column(doc, "shares_diluted", "y"), [200] * 6)
        self.assertEqual(B.column(doc, "shares_diluted", "y", "first")[0], 100)

    def test_a_restated_profit_per_share_alone_is_not_a_split(self):
        f = company()
        s, e = f.bounds(2023)
        first = B.build(f.facts(), "MADE", "s")[0]
        was = cell(first, "eps_diluted", "y", fy=2023)[0]
        f.add(TAGS["eps"][0], "USD/shares", s.isoformat(), e.isoformat(), was / 2, "2025-02-14", "10-K", 2024, "FY")
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(doc["splits"], [])
        self.assertNotIn("ya", doc["items"]["eps_diluted"])

    def test_a_share_count_restated_alone_is_a_correction_not_a_split(self):
        f = company()
        for fy in (2021, 2022):                                   # a later filing states both years' share counts at a seventeenth: earnings per share untouched
            s, e = f.bounds(fy)
            f.add(TAGS["shares"][0], "shares", s.isoformat(), e.isoformat(), 100.0 / 17, "2026-02-14", "10-K", 2025, "FY")
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(doc["splits"], [])
        seen = B.split_events(B.Book(f.facts()), every=True)
        self.assertEqual([(e["periods"], e["backed_by_eps"], e["taken"]) for e in seen], [(2, 0, False)])

    def test_clean_ratios(self):
        self.assertEqual(B._snap(3.99), (4.0, True))
        self.assertEqual(B._snap(7.004), (7.0, True))
        self.assertEqual(B._snap(0.0501), (1.0 / 20, True))
        self.assertEqual(B._snap(1.37)[1], False)


class Together(unittest.TestCase):
    def test_lines_worked_out_from_others(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        self.assertAlmostEqual(cell(doc, "gross_profit", "y", fy=2025)[0], 0.4 * 460 * 1.6, places=6)
        self.assertIn(len(doc["years"]) - 1, doc["items"]["gross_profit"]["yd"])
        self.assertEqual(cell(doc, "total_debt", "y", fy=2025)[0], 352)       # 320 long-term + 32 due within a year
        self.assertEqual(cell(doc, "liabilities", "y", fy=2025)[0], 1630 - 670)    # not filed: assets less equity
        self.assertEqual(len(doc["items"]["liabilities"]["yd"]), len(doc["years"]))
        f = company()
        f.add("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", "USD", None, "2025-12-31", 700.0, "2026-02-14", "10-K", 2025, "FY")
        doc, _ = B.build(f.facts(), "MADE", "s")
        self.assertEqual(cell(doc, "liabilities", "y", fy=2025)[0], round(1600 + 30 - 700))

    def test_metrics_on_the_figures_as_they_stand(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        m = doc["metrics"]["y"]
        self.assertEqual(m["gross_margin_pct"][-1], 40.0)
        self.assertEqual(m["net_margin_pct"][-1], 10.0)
        self.assertAlmostEqual(m["free_cash_flow"][-1], 0.10 * 460 * 1.6, places=6)
        self.assertAlmostEqual(m["revenue_growth_pct"][-1], 100 * (1.6 / 1.5 - 1), places=2)
        self.assertIsNone(m["revenue_growth_pct"][0])
        q = doc["metrics"]["q"]
        self.assertAlmostEqual(q["revenue_growth_pct"][-1], 100 * (1.6 / 1.5 - 1), places=2)   # against the same quarter a year before

    def test_the_index_line_the_table_of_years_and_no_number_of_the_filer(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        self.assertEqual(B.index_row(doc)[:6], ["MADE", "Made Up Corp", 2017, 2025, 9, 28])
        row = B.panel_row(doc)
        self.assertEqual(row["fy"][-1], 2025)
        self.assertEqual(row["revenue"][-1], 736)
        self.assertEqual(row["filed"][-1], "2026-02-14")
        text = json.dumps(doc)
        for banned in ("accn", "\"cik\"", "0000000000-00-000000", "CIK"):
            self.assertNotIn(banned, text)

    def test_beside_the_paid_source(self):
        doc, _ = B.build(company().facts(), "MADE", "s")
        pairs = B.beside(B.panel_row(doc), {"2025-12-31": {"revenue": 736.0, "netIncome": 70.0, "capitalExpenditure": -36.8, "totalAssets": "n/a"},
                                            "2024-12-30": {"revenue": 690.0}, "1999-12-31": {"revenue": 1.0}})
        self.assertEqual(len(pairs), 2)
        got = B.score(pairs)
        self.assertEqual(got["revenue"], {"n": 2, "within_1": 2, "within_5": 2, "within_10": 2, "median": 0.0, "as_first_filed": 0})
        self.assertEqual(got["net_income"]["within_5"], 0)
        self.assertEqual(got["capex"]["within_1"], 1)                          # the paid source writes spending as a negative

    def test_the_paid_source_may_hold_a_year_as_first_filed(self):
        f = company()
        s, e = f.bounds(2023)
        f.add(TAGS["revenue"][0], "USD", s.isoformat(), e.isoformat(), 600.0, "2026-02-14", "10-K", 2025, "FY")      # filed 644 first
        doc, _ = B.build(f.facts(), "MADE", "s")
        row = B.panel_row(doc)
        place = row["fy"].index(2023)
        self.assertEqual(row["revenue"][place], 600)
        self.assertEqual(row["first"]["revenue"], {str(place): 644})
        self.assertEqual(B.panel_first(row, "revenue")[place], 644)
        self.assertEqual(B.panel_first(row, "revenue")[-1], 736)
        got = B.score(B.beside(row, {"2023-12-31": {"revenue": 644.0}, "2025-12-31": {"revenue": 736.0}}))
        self.assertEqual(got["revenue"], {"n": 2, "within_1": 2, "within_5": 2, "within_10": 2, "median": 0.0, "as_first_filed": 1})
        self.assertNotIn("total_debt", [ours for ours, _ in B.BESIDE])


class RealFilers(unittest.TestCase):
    raw, docs = {}, {}

    def setUp(self):
        if not FIXTURE.exists():
            self.skipTest("the real documents have not been cut yet (ops 7331)")
        if not RealFilers.raw:
            RealFilers.raw = json.loads(gzip.decompress(FIXTURE.read_bytes()))
            RealFilers.docs = {t: B.build(f, t, "2026-12-07T00:00:00+00:00")[0] for t, f in RealFilers.raw.items()}

    def test_every_filer_cut_gives_a_history(self):
        for t, doc in self.docs.items():
            self.assertIsNotNone(doc, t)
            self.assertEqual(doc["schema"], B.SCHEMA)
            years = [y["fy"] for y in doc["years"]]
            self.assertEqual(years, sorted(set(years)), t)
            for row in doc["items"].values():
                self.assertEqual(len(row["y"]), len(doc["years"]))
                self.assertEqual(len(row["q"]), len(doc["quarters"]))

    def test_apple_twenty_years_two_splits(self):
        d = self.docs["AAPL"]
        self.assertEqual([y["fy"] for y in d["years"]], list(range(2007, 2027)))
        # 1.4.0: fiscal 2018 revenue was filed on 2018-11-05 under Revenues; the newer tag repeats it only on 2019-10-31
        self.assertEqual(cell(d, "revenue", "y", fy=2018), [265595000000, "2018-11-05"])
        self.assertEqual(cell(d, "revenue", "y", fy=2022), [394328000000, "2022-10-28"])
        self.assertEqual([(e["ratio"], e["after"], e["by"]) for e in d["splits"]], [(7.0, "2014-04-24", "2014-07-23"), (4.0, "2020-07-31", "2020-10-30")])
        self.assertEqual(cell(d, "eps_diluted", "y", fy=2012), [44.15, "2012-10-31", 6.31, "2014-10-27"])      # as filed; then on seven-for-one
        self.assertEqual(B.column(d, "eps_diluted")[5], 1.5775)                                                  # and on today's shares: 6.31 / 4
        self.assertEqual(B.column(d, "eps_diluted", "y", "first")[5], 44.15)
        self.assertEqual(B.column(d, "shares_diluted")[5], 6617483000 * 4)
        self.assertEqual(d["items"]["revenue"]["tags"], [[2007, "SalesRevenueNet"], [2016, "Revenues"], [2017, "RevenueFromContractWithCustomerExcludingAssessedTax"]])
        self.assertTrue(d["years"][0]["comparative"])                    # 2007 is known from the first 10-K filed with tags, for 2009
        self.assertEqual(d["years"][0]["filed"], "2009-10-27")
        self.assertNotIn("comparative", d["years"][-1])

    def test_apple_quarters_filed_and_worked_out(self):
        d = self.docs["AAPL"]
        self.assertEqual(cell(d, "revenue", "q", fy=2025, q=1), [124300000000, "2025-01-31"])
        self.assertEqual(cell(d, "revenue", "q", fy=2025, q=4), [102466000000, "2025-10-31"])                  # the year less nine months
        where = {(x["fy"], x["q"]): j for j, x in enumerate(d["quarters"])}
        self.assertIn(where[(2025, 4)], d["items"]["revenue"]["qd"])
        self.assertNotIn(where[(2025, 1)], d["items"]["revenue"]["qd"])
        self.assertEqual(cell(d, "operating_cash_flow", "q", fy=2025, q=2), [23952000000, "2025-05-02"])       # six months less three
        self.assertIn(where[(2025, 2)], d["items"]["operating_cash_flow"]["qd"])
        self.assertEqual(d["quarters"][-1]["end"], "2026-09-26")

    def test_fiscal_years_that_are_not_calendar_years(self):
        self.assertEqual((self.docs["NVDA"]["years"][-1]["fy"], self.docs["NVDA"]["years"][-1]["end"]), (2026, "2026-01-25"))      # the company's own name for it
        self.assertEqual((self.docs["TGT"]["years"][-1]["fy"], self.docs["TGT"]["years"][-1]["end"]), (2025, "2026-01-31"))        # another company, the year before
        self.assertEqual(cell(self.docs["NVDA"], "revenue", "y", fy=2024)[0], 60922000000)
        self.assertEqual(cell(self.docs["TGT"], "revenue", "y", fy=2022)[0], 109120000000)
        self.assertEqual([e["ratio"] for e in self.docs["NVDA"]["splits"]], [4.0, 10.0])
        deck = [y["fy"] for y in self.docs["DECK"]["years"]]
        self.assertNotIn(2014, deck)                                     # it moved its year end from December to March: no fiscal 2014
        self.assertEqual((deck[5], deck[6]), (2013, 2015))
        self.assertEqual(cell(self.docs["DECK"], "revenue", "y", fy=2024)[0], 4287763000)

    def test_a_sixteen_week_quarter_and_a_bank(self):
        cost = self.docs["COST"]
        last = cost["quarters"][-1]
        self.assertEqual((last["fy"], last["q"], last["start"], last["end"]), (2026, 4, "2026-05-11", "2026-08-30"))
        self.assertEqual(cell(cost, "revenue", "q", fy=2026, q=4)[0], 95723000000)
        self.assertEqual(cell(cost, "revenue", "y", fy=2023)[0], 242290000000)
        jpm = self.docs["JPM"]
        self.assertEqual(cell(jpm, "net_income", "y", fy=2023)[0], 49552000000)
        self.assertNotIn("gross_profit", jpm["items"])
        self.assertEqual(jpm["splits"], [])
        self.assertEqual(self.docs["CELH"]["splits"][0]["ratio"], 3.0)
        self.assertEqual(cell(self.docs["CELH"], "eps_diluted", "y", fy=2022), [-2.63, "2023-03-01", -0.88, "2024-02-29"])

    def test_no_number_of_a_filer_or_a_filing_is_kept(self):
        import re
        for t, doc in self.docs.items():
            text = json.dumps(doc)
            self.assertIsNone(re.search(r"\b\d{10}-\d{2}-\d{6}\b", text), t)
            self.assertNotIn("accn", text)
            self.assertNotIn("\"cik\"", text)


# ------------------------------------------------------------------------------------------------- the engine's run
import lambda_function as L  # noqa: E402
from datetime import datetime, timezone  # noqa: E402
import io  # noqa: E402


class Memory(object):
    """A bucket in memory: get_object, put_object, list_objects_v2."""

    def __init__(self):
        self.objects, self.puts, self.tick = {}, [], 0

    def put_object(self, Bucket, Key, Body, **kw):
        self.tick += 1
        self.objects[Key] = (Body if isinstance(Body, bytes) else Body.encode("utf-8"), datetime(2026, 12, 7, 0, 0, self.tick % 60, tzinfo=timezone.utc).replace(minute=self.tick // 60 % 60))
        self.puts.append(Key)
        return {}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, **kw):
        return {"Contents": [{"Key": k, "LastModified": v[1], "Size": len(v[0])} for k, v in sorted(self.objects.items()) if k.startswith(Prefix)]}

    def read(self, key):
        body = self.objects[key][0]
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)


def bucket(filers_, index=None):
    """filers_ {registration number: (tickers, Filer)}"""
    m = Memory()
    tickers = {}
    for number, (names, f) in filers_.items():
        m.put_object(L.S3_BUCKET, L.RAW_PREFIX + "CIK%010d.json" % number, json.dumps(f.facts()).encode())
        for t in names:
            tickers[t] = {"cik": number}
    m.put_object(L.S3_BUCKET, L.INDEX, json.dumps({"tickers": tickers if index is None else index}).encode())
    m.puts = []
    return m


NOW = datetime(2026, 12, 8, 8, 10, tzinfo=timezone.utc)                     # a Tuesday
QUIET = lambda *a, **k: None                                               # noqa: E731


class Engine(unittest.TestCase):
    def two(self):
        return bucket({321: (["MADE"], company()), 654: (["TWOA", "TWOB"], company(first=2021, name="Two Classes Inc"))})

    def test_a_run_keeps_a_history_for_each_ticker_and_the_index(self):
        m = self.two()
        got = L.run(m, NOW, {}, log=QUIET)
        self.assertEqual(got["run"]["read"], 2)
        self.assertEqual(got["counts"]["companies"], 3)
        self.assertEqual(sorted(k for k in m.puts if "/t/" in k), [L.TICKER % t for t in ("MADE", "TWOA", "TWOB")])
        self.assertEqual(m.read(L.TICKER % "TWOB")["ticker"], "TWOB")
        doc = m.read(L.DOCUMENT)
        self.assertTrue(doc["ok"])
        self.assertEqual([r[0] for r in doc["rows"]], ["MADE", "TWOA", "TWOB"])
        self.assertEqual(doc["columns"][:5], ["ticker", "name", "first_fy", "last_fy", "years"])
        self.assertEqual(doc["counts"]["fiscal_years"], 9 + 7 + 7)
        self.assertEqual(len(doc["lines"]), len(B.ITEMS))
        self.assertEqual((doc["companies"], doc["series_count"]), (3, sum(r[10] for r in doc["rows"])))
        self.assertEqual(doc["columns"][-1], "lines")
        beat = m.read(L.HEARTBEAT)
        self.assertEqual((beat["generated_at"], beat["version"], beat["companies"]), (doc["generated_at"], B.VERSION, 3))
        self.assertEqual(beat["tickers"], sorted(r[0] for r in doc["rows"]))
        self.assertEqual(beat["statements"], {"schema": R.SCHEMA, "mapping": R.VERSION, "paths": list(R.PATHS)})
        self.assertEqual(doc["statements_for_engines"]["mapping"], R.VERSION)
        # every company's document carries the three statements the way engines ask for them, and the fleet's reader reads them
        for ticker in beat["tickers"]:
            kept = m.read(L.TICKER % ticker)
            self.assertEqual((kept["statements"]["schema"], kept["statements"]["mapping"], sorted(kept["statements"]["columns"])), (R.SCHEMA, R.VERSION, sorted(R.PATHS)))
            for path in R.PATHS:
                made = R.rows_from(kept, path, "annual", 3, ticker)
                self.assertEqual(S.rows_from(kept, path, "annual", 3, ticker), made, (ticker, path))
                self.assertEqual(S.rows_from(kept, path, "quarter", 5, ticker), R.rows_from(kept, path, "quarter", 5, ticker), (ticker, path))
        self.assertEqual(S.COMPANY, L.TICKER)
        panel = m.read(L.PANEL)
        self.assertEqual(panel["tickers"]["MADE"]["revenue"][-1], 736)
        self.assertEqual(sorted(panel["tickers"]), ["MADE", "TWOA", "TWOB"])

    def test_only_a_document_written_since_is_read_again(self):
        m = self.two()
        L.run(m, NOW, {}, log=QUIET)
        m.puts = []
        again = L.run(m, NOW, {}, log=QUIET)
        self.assertEqual(again["run"]["changed_since_last_read"], 0)
        self.assertEqual([k for k in m.puts if "/t/" in k], [])
        self.assertEqual(again["counts"]["companies"], 3)                      # the index stays whole
        m.put_object(L.S3_BUCKET, L.RAW_PREFIX + "CIK%010d.json" % 321, json.dumps(company(last=2026).facts()).encode())
        m.puts = []
        third = L.run(m, NOW, {}, log=QUIET)
        self.assertEqual(third["run"]["read"], 1)
        self.assertEqual([k for k in m.puts if "/t/" in k], [L.TICKER % "MADE"])
        self.assertEqual(m.read(L.DOCUMENT)["rows"][0][3], 2026)

    def test_when_the_time_is_up_the_rest_waits(self):
        m = bucket({n: (["T%d" % n], company()) for n in range(100, 140)})
        ticks = iter(range(0, 100000, 400))                                    # every look at the clock is 400 seconds later
        first = L.run(m, NOW, {}, log=QUIET, clock=lambda: next(ticks))
        self.assertGreater(first["run"]["left_for_the_next_run"], 0)
        self.assertLess(first["run"]["read"], 40)
        second = L.run(m, NOW, {}, log=QUIET)
        self.assertEqual(second["run"]["read"], 40 - first["run"]["read"])
        self.assertEqual(second["counts"]["companies"], 40)

    def test_a_dry_run_writes_nothing(self):
        m = self.two()
        got = L.run(m, NOW, {"dry_run": True, "tickers": ["TWOA"]}, log=QUIET)
        self.assertEqual(m.puts, [])
        self.assertEqual(got["run"]["read"], 1)
        self.assertEqual(got["shown"]["TWOA"][0], "TWOA")
        self.assertEqual(L.run(m, NOW, {"dry_run": True}, log=QUIET)["counts"]["companies"], 3)
        self.assertEqual(m.puts, [])

    def test_a_filer_without_a_history_is_counted_and_not_read_again(self):
        foreign = Filer(name="Foreign Plc")
        foreign.add(TAGS["revenue"][0], "USD", "2025-01-01", "2025-12-31", 5.0, "2026-03-01", "20-F", 2025, "FY")
        m = bucket({321: (["MADE"], company()), 777: (["FORN"], foreign)})
        got = L.run(m, NOW, {}, log=QUIET)
        self.assertEqual(got["counts"]["without_a_history"], 1)
        doc = m.read(L.DOCUMENT)
        self.assertEqual(list(doc["without_a_history"].values()), [1])
        self.assertNotIn(L.TICKER % "FORN", m.objects)
        self.assertEqual(L.run(m, NOW, {}, log=QUIET)["run"]["changed_since_last_read"], 0)

    def test_nothing_is_written_when_the_index_is_gone_or_the_companies_shrink(self):
        m = self.two()
        L.run(m, NOW, {}, log=QUIET)
        kept = m.objects[L.DOCUMENT]
        m.objects[L.INDEX] = (b"not json", m.objects[L.INDEX][1])
        m.puts = []
        got = L.run(m, NOW, {}, log=QUIET)
        self.assertTrue(got["refused"])
        self.assertEqual(m.puts, [])
        self.assertEqual(m.objects[L.DOCUMENT], kept)

    def test_no_number_of_a_filer_is_kept_anywhere(self):
        m = self.two()
        L.run(m, NOW, {}, log=QUIET)
        for key, (body, _) in m.objects.items():
            if key.startswith(L.RAW_PREFIX) or key == L.INDEX:
                continue
            text = (gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body).decode()
            for banned in ("CIK", "0000000321", "0000000654", "\"cik\"", "accn"):
                self.assertNotIn(banned, text, key)

    def test_the_score_beside_the_paid_source(self):
        m = self.two()
        rows = ["symbol,date,reportedCurrency,cik,fiscalYear,period,revenue,netIncome,epsDiluted",
                "MADE,2025-12-31,USD,321,2025,FY,736,70,0.736", "MADE,2024-12-31,USD,321,2024,FY,690,69,0.69", "MADE,2023-12-31,EUR,321,2023,FY,1,1,1", "ELSE,2025-12-31,USD,9,2025,FY,5,5,5"]
        m.put_object(L.S3_BUCKET, L.PAID + "income-statement-bulk/2025/annual.csv.gz", gzip.compress("\n".join(rows).encode()))
        m.put_object(L.S3_BUCKET, L.PAID + "income-statement-bulk/2025/Q1.csv.gz", gzip.compress(rows[0].encode()))
        got = L.run(m, NOW, {}, log=QUIET)                                     # the first whole fill scores once, whatever the weekday
        score = m.read(L.DOCUMENT)["beside_the_paid_source"]
        self.assertEqual(score["companies"], 1)
        self.assertEqual(score["company_years"], 2)
        self.assertEqual(score["lines"]["revenue"]["within_1"], 2)
        self.assertEqual(score["lines"]["net_income"]["n"], 2)
        self.assertEqual(score["years_of_the_paid_source"], ["2025"])
        self.assertIsNotNone(got)
        m.objects.pop(L.PAID + "income-statement-bulk/2025/annual.csv.gz")
        L.run(m, NOW, {}, log=QUIET)                                           # a Tuesday: the score kept is carried
        self.assertEqual(m.read(L.DOCUMENT)["beside_the_paid_source"], score)

    def test_the_folders_and_the_schedule(self):
        cfg = json.loads((HERE.parent / "config.json").read_text())
        self.assertEqual(cfg["timeout"], 900)
        self.assertLess(L.BUDGET_S, cfg["timeout"] - 120)
        self.assertLessEqual(len(cfg["description"]), 256)
        self.assertEqual(cfg["eventbridge_scheduler"]["cron"], "cron(10 8 * * ? *)")
        self.assertTrue(L.TICKER.startswith(L.ROOT) and L.PANEL.startswith(L.ROOT) and L.STATE.startswith(L.ROOT))
        source = (HERE.parent / "source" / "lambda_function.py").read_text() + (HERE.parent / "source" / "fh_build.py").read_text()
        for word in ("urllib", "requests", "http.client", "sec.gov", "financialmodelingprep"):
            self.assertNotIn(word, source)                                     # no provider is asked: the warehouse is read


if __name__ == "__main__":
    unittest.main(verbosity=1)
