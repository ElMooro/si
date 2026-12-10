"""The three statements from the system's own bank of SEC filings, in the paid source's shape (2026-12-07).

The owner, 2026-12-07: "Everything should read the new bank. We are moving away from all paid sources so we should
rely on our bank and data.html to feed all engines."

aws/shared/sec_statement_rows.py (the mapping - imported by the bank alone) turns a company's document in the
fundamentals history bank into the rows the paid source serves for /stable/income-statement,
/stable/balance-sheet-statement and /stable/cash-flow-statement; the bank keeps them inside the document.
aws/shared/sec_statements.py (the reader - carried by every engine) only reads what the bank kept, so a better mapping
never needs the fleet redeployed.  aws/shared/fmp_bank.statements() asks the reader first, and aws/shared/fmp_bankfirst
answers an engine's own request from it - when the switch file says so, the bank has run within two days and the
company's document carries the statement.  Everything else goes on to the paid bank exactly as before.
"""
import gzip
import importlib.util
import io
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
BANK = ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history"
for path in (SHARED, BANK / "source"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
import fh_build as B  # noqa: E402
import fmp_bank  # noqa: E402
import fmp_bankfirst  # noqa: E402
import sec_statement_rows as R  # noqa: E402
import sec_statements as S  # noqa: E402

S.TODAY = "2026-12-07"            # the day the fixtures were cut: the reader's "is this company behind?" rule is held to it, not to the clock
FACTS = json.loads(gzip.decompress((BANK / "tests" / "fixtures" / "company-facts.json.gz").read_bytes()))
STAMP = "2026-12-07T08:10:00+00:00"


def banked(ticker):
    """A company's document as the bank keeps it: its history, and the three statements made from it."""
    doc = B.build(FACTS[ticker], ticker, STAMP)[0]
    doc["statements"] = R.block(doc)
    return doc


EVERY = {t: banked(t) for t in sorted(FACTS)}
APPLE, BANKED, COSTCO = EVERY["AAPL"], EVERY["JPM"], EVERY["COST"]
BARE = {k: v for k, v in APPLE.items() if k != "statements"}            # a document from before the bank kept statements
STABLE = "https://financialmodelingprep.com/stable/"


def year(rows, fy):
    return next(r for r in rows if r["fiscalYear"] == str(fy))


# ------------------------------------------------------------------------------------------------- the rows themselves
def test_the_statements_and_the_bank_name_the_same_places():
    spec = importlib.util.spec_from_file_location("fundamentals_history_engine_for_statements", BANK / "source" / "lambda_function.py")
    engine = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(engine)
    assert (S.ROOT, S.COMPANY, S.HEARTBEAT) == (engine.ROOT, engine.TICKER, engine.HEARTBEAT)
    assert (R.BANK_SCHEMA, R.SCHEMA) == (B.SCHEMA, S.SCHEMA) and engine.R is not None
    assert fmp_bank.OWN_ROOT == S.ROOT and S.SWITCH.startswith(S.ROOT)
    assert R.PATHS == tuple(R.COLUMNS) == S.PATHS and set(R.PATHS) <= set(fmp_bank.STATEMENTS)
    assert S.spell("brk.b") == "BRK-B" and S.spell(" aapl ") == "AAPL"
    read = {key for item in B.ITEMS for key in [item["key"]]}
    named = set()
    source = (SHARED / "sec_statement_rows.py").read_text(encoding="utf-8")
    for quoted in __import__("re").findall(r'c\("([a-z_0-9]+)", (?:i|before)\)', source):
        named.add(quoted)
    assert named and named <= read | {"gross_profit", "liabilities", "total_debt"}, sorted(named - read)     # every line asked of the bank is one it keeps


def test_rows_carry_the_paid_sources_columns_in_its_order_and_its_types():
    for ticker, doc in EVERY.items():
        for path in R.PATHS:
            for period in ("annual", "quarter"):
                rows = R.rows_from(doc, path, period, None, ticker)
                if rows is None:
                    continue
                for row in rows:
                    assert tuple(row) == R.COLUMNS[path], (ticker, path)
                    assert "cik" not in row                                              # the bank keeps no registration number
                    assert all(isinstance(row[k], str) for k in R.LABELS), (ticker, path)
                    assert row["symbol"] == ticker and row["reportedCurrency"] == "USD" and row["fiscalYear"].isdigit()
                    assert row["period"] == ("FY" if period == "annual" else "Q%d" % int(row["period"][1]))
                    assert len(row["date"]) == 10 and row["filingDate"] >= row["date"] and row["acceptedDate"] == row["filingDate"] + " 00:00:00"
                    for name in R.COLUMNS[path][len(R.LABELS):]:
                        assert isinstance(row[name], (int, float)) and not isinstance(row[name], bool), (ticker, path, name, row[name])
                assert [r["date"] for r in rows] == sorted((r["date"] for r in rows), reverse=True), (ticker, path, period)      # newest first
    assert R.rows_from(APPLE, "income-statement", "annual", 3, "AAPL")[0]["fiscalYear"] == str(APPLE["years"][-1]["fy"])
    assert len(R.rows_from(APPLE, "income-statement", "annual", 3)) == 3 and len(R.rows_from(APPLE, "balance-sheet-statement", "quarter", 8)) == 8
    assert len(R.rows_from(APPLE, "income-statement", "annual", None)) == len(APPLE["years"])       # any depth: all the bank holds
    assert {r["period"] for r in R.rows_from(APPLE, "cash-flow-statement", "Q2", None)} == {"Q2"}
    assert R.rows_from(APPLE, "income-statement", "FY", 1)[0]["period"] == "FY"


def test_apples_fiscal_2025_reads_as_its_filing_and_as_the_paid_source_signs_it():
    """Held against Apple's 10-K for the year to 27 September 2025 (millions of dollars), the figures the paid source
    serves for the same year, and its signs."""
    m = 10 ** 6
    income = year(R.rows_from(APPLE, "income-statement", "annual", None, "AAPL"), 2025)
    assert (income["date"], income["filingDate"], income["period"], income["symbol"]) == ("2025-09-27", "2025-10-31", "FY", "AAPL")
    for name, want in (("revenue", 416161), ("costOfRevenue", 220960), ("grossProfit", 195201), ("researchAndDevelopmentExpenses", 34550),
                       ("generalAndAdministrativeExpenses", 8077), ("sellingAndMarketingExpenses", 19524), ("sellingGeneralAndAdministrativeExpenses", 27601),
                       ("operatingExpenses", 62151), ("costAndExpenses", 283111), ("operatingIncome", 133050), ("depreciationAndAmortization", 11698),
                       ("ebit", 132729),                                                        # as the paid source writes it: profit before tax plus interest expense
                       ("ebitda", 144427), ("totalOtherIncomeExpensesNet", -321), ("nonOperatingIncomeExcludingInterest", 321), ("incomeBeforeTax", 132729), ("incomeTaxExpense", 20719), ("netIncome", 112010),
                       ("netIncomeFromContinuingOperations", 112010), ("bottomLineNetIncome", 112010), ("otherExpenses", 0), ("netIncomeFromDiscontinuedOperations", 0)):
        assert income[name] == want * m, (name, income[name])
    assert (income["eps"], income["epsDiluted"]) == (7.49, 7.46) and round(income["weightedAverageShsOutDil"] / m) == 15005
    balance = year(R.rows_from(APPLE, "balance-sheet-statement", "annual", None, "AAPL"), 2025)
    for name, want in (("cashAndCashEquivalents", 35934), ("shortTermInvestments", 18763), ("cashAndShortTermInvestments", 54697), ("accountsReceivables", 39777),
                       ("otherReceivables", 33180), ("netReceivables", 72957), ("inventory", 5718), ("otherCurrentAssets", 14585), ("totalCurrentAssets", 147957),
                       ("propertyPlantEquipmentNet", 49834), ("longTermInvestments", 77723), ("taxAssets", 20777), ("totalNonCurrentAssets", 211284), ("totalAssets", 359241),
                       ("accountPayables", 69860), ("shortTermDebt", 20329), ("capitalLeaseObligationsCurrent", 2117), ("deferredRevenue", 9055),
                       ("totalCurrentLiabilities", 165631), ("longTermDebt", 78328), ("totalNonCurrentLiabilities", 119877), ("totalLiabilities", 285508),
                       ("retainedEarnings", -14264), ("totalStockholdersEquity", 73733), ("totalEquity", 73733), ("totalLiabilitiesAndTotalEquity", 359241),
                       ("totalInvestments", 96486), ("capitalLeaseObligations", 13720),
                       ("totalDebt", 112377), ("netDebt", 76443),                               # what is borrowed (98,657) and what is owed on leases (13,720)
                       ("goodwill", 0), ("minorityInterest", 0)):
        assert balance[name] == want * m, (name, balance[name])
    # the parts named add up to each total, the "other" line being what is left of it
    assert balance["totalCurrentLiabilities"] == sum(balance[k] for k in ("accountPayables", "accruedExpenses", "shortTermDebt", "capitalLeaseObligationsCurrent", "taxPayables",
                                                                         "deferredRevenue", "otherCurrentLiabilities"))
    assert balance["totalNonCurrentAssets"] == sum(balance[k] for k in ("propertyPlantEquipmentNet", "goodwill", "intangibleAssets", "longTermInvestments", "taxAssets",
                                                                       "otherNonCurrentAssets"))
    assert balance["totalNonCurrentLiabilities"] == sum(balance[k] for k in ("longTermDebt", "capitalLeaseObligationsNonCurrent", "deferredRevenueNonCurrent",
                                                                            "deferredTaxLiabilitiesNonCurrent", "otherNonCurrentLiabilities"))
    flows = year(R.rows_from(APPLE, "cash-flow-statement", "annual", None, "AAPL"), 2025)
    for name, want in (("netIncome", 112010), ("depreciationAndAmortization", 11698), ("stockBasedCompensation", 12863), ("inventory", 1400), ("accountsPayables", 902),
                       ("accountsReceivables", -6682),                                           # trade receivables rose: cash out (the paid source adds vendor receivables: -7,029)
                       ("netCashProvidedByOperatingActivities", 111482), ("operatingCashFlow", 111482), ("investmentsInPropertyPlantAndEquipment", -12715),
                       ("capitalExpenditure", -12715), ("freeCashFlow", 98767), ("purchasesOfInvestments", -24407), ("salesMaturitiesOfInvestments", 53797),
                       ("otherInvestingActivities", -1480), ("netCashProvidedByInvestingActivities", 15195), ("longTermNetDebtIssuance", -6451),
                       ("shortTermNetDebtIssuance", -2032), ("netDebtIssuance", -8483), ("commonStockRepurchased", -90711), ("netStockIssuance", -90711),
                       ("netCommonStockIssuance", -90711), ("commonStockIssuance", 0), ("netDividendsPaid", -15421), ("commonDividendsPaid", -15421),
                       ("netCashProvidedByFinancingActivities", -120686), ("netChangeInCash", 5991), ("cashAtEndOfPeriod", 35934), ("cashAtBeginningOfPeriod", 29943),
                       ("incomeTaxesPaid", 43400), ("otherNonCashItems", 0), ("netPreferredStockIssuance", 0)):
        assert flows[name] == want * m, (name, flows[name])
    assert flows["netCashProvidedByInvestingActivities"] == sum(flows[k] for k in ("investmentsInPropertyPlantAndEquipment", "acquisitionsNet", "purchasesOfInvestments",
                                                                                  "salesMaturitiesOfInvestments", "otherInvestingActivities"))
    assert flows["netCashProvidedByFinancingActivities"] == sum(flows[k] for k in ("netDebtIssuance", "netStockIssuance", "netDividendsPaid", "otherFinancingActivities"))
    assert flows["changeInWorkingCapital"] == flows["operatingCashFlow"] - flows["netIncome"] - flows["depreciationAndAmortization"] - flows["stockBasedCompensation"] - flows["deferredIncomeTax"]
    assert flows["otherWorkingCapital"] == flows["changeInWorkingCapital"] - flows["accountsReceivables"] - flows["inventory"] - flows["accountsPayables"]


def test_a_lender_and_a_retailer_stand_in_too():
    jpm = R.rows_from(BANKED, "income-statement", "annual", 2, "JPM")
    assert jpm and jpm[0]["revenue"] > 10 ** 11 and jpm[0]["netIncome"] > 10 ** 10 and jpm[0]["costOfRevenue"] == 0 and jpm[0]["grossProfit"] == 0      # a bank files no cost of revenue: nothing is made up
    assert jpm[0]["operatingIncome"] == jpm[0]["incomeBeforeTax"] > 0 and jpm[0]["totalOtherIncomeExpensesNet"] == 0     # no operating line filed: profit before tax, as the paid source writes it
    assert jpm[0]["ebit"] == jpm[0]["incomeBeforeTax"] + jpm[0]["interestExpense"] and jpm[0]["nonOperatingIncomeExcludingInterest"] == 0
    assert R.rows_from(BANKED, "balance-sheet-statement", "annual", 1)[0]["totalAssets"] > 3 * 10 ** 12
    assert R.rows_from(BANKED, "cash-flow-statement", "quarter", 4, "JPM")[0]["symbol"] == "JPM"
    cost = R.rows_from(COSTCO, "income-statement", "annual", 1, "COST")[0]
    assert cost["grossProfit"] == cost["revenue"] - cost["costOfRevenue"] and 0.10 < cost["grossProfit"] / cost["revenue"] < 0.16
    for ticker, doc in EVERY.items():
        assert R.rows_from(doc, "income-statement", "annual", 1, ticker), ticker
        assert R.rows_from(doc, "balance-sheet-statement", "quarter", 1, ticker), ticker


def test_the_sums_a_reader_relies_on_hold_in_every_row():
    for ticker, doc in EVERY.items():
        for period in ("annual", "quarter"):
            for row in R.rows_from(doc, "balance-sheet-statement", period, None) or []:
                assert row["cashAndShortTermInvestments"] == row["cashAndCashEquivalents"] + row["shortTermInvestments"]
                assert row["goodwillAndIntangibleAssets"] == row["goodwill"] + row["intangibleAssets"]
                assert row["netReceivables"] == row["accountsReceivables"] + row["otherReceivables"]
                assert row["totalLiabilitiesAndTotalEquity"] in (row["totalAssets"], doc_value(doc, "liabilities_and_equity", period, row))
                if row["totalDebt"]:
                    assert row["netDebt"] == row["totalDebt"] - row["cashAndCashEquivalents"]
                if row["totalCurrentAssets"] and row["otherCurrentAssets"] >= 0 and not doc_value(doc, "other_current_assets", period, row):
                    assert row["totalCurrentAssets"] == (row["cashAndShortTermInvestments"] + row["netReceivables"] + row["inventory"] + row["prepaids"]
                                                         + row["otherCurrentAssets"]), (ticker, row["date"])           # the parts add up to the total
            for row in R.rows_from(doc, "cash-flow-statement", period, None) or []:
                assert row["freeCashFlow"] == row["operatingCashFlow"] + row["capitalExpenditure"], (ticker, row["date"])
                if period == "annual":                                                   # money out, as the paid source signs it (a quarter made from a
                    assert row["capitalExpenditure"] <= 0 and row["commonStockRepurchased"] <= 0 and row["netDividendsPaid"] <= 0, (ticker, row["date"])     # restated year can cross zero)
                assert row["capitalExpenditure"] == row["investmentsInPropertyPlantAndEquipment"] and row["operatingCashFlow"] == row["netCashProvidedByOperatingActivities"]
            for row in R.rows_from(doc, "income-statement", period, None) or []:
                if row["operatingIncome"] and row["incomeBeforeTax"]:
                    assert row["totalOtherIncomeExpensesNet"] == row["incomeBeforeTax"] - row["operatingIncome"]
                if row["ebit"]:
                    assert abs(row["ebitda"] - (row["ebit"] + row["depreciationAndAmortization"])) < 1


def doc_value(doc, key, period, row):
    axis = "y" if period == "annual" else "q"
    places = doc["years" if axis == "y" else "quarters"]
    i = next(n for n, p in enumerate(places) if p["end"] == row["date"])
    col = R._column(doc, key, axis)
    return col[i] if col else None


def test_a_year_of_cash_starts_where_the_year_before_ended():
    rows = R.rows_from(APPLE, "cash-flow-statement", "annual", None)
    joined = 0
    for newer, older in zip(rows, rows[1:]):
        if newer["cashAtBeginningOfPeriod"] and older["cashAtEndOfPeriod"]:
            assert newer["cashAtBeginningOfPeriod"] == older["cashAtEndOfPeriod"], newer["date"]
            joined += 1
    assert joined >= 5


def test_the_bank_does_not_stand_in_where_it_would_mislead():
    assert R.rows_from(None, "income-statement") is None and R.rows_from({}, "income-statement") is None
    assert R.rows_from(APPLE, "ratios") is None and R.rows_from(APPLE, "income-statement-growth") is None        # only the three statements
    assert R.rows_from(dict(APPLE, schema="something-else"), "income-statement") is None
    assert R.rows_from(dict(APPLE, years=[]), "income-statement") is None
    # the newest year lacks a leading line: the paid bank is asked instead (mapping 1.1.0 leads the income statement
    # with net income alone - commit 25b706f2 - so that is the line taken away here)
    items = json.loads(json.dumps(APPLE["items"]))
    for lead in R.LEAD["income-statement"]:
        items[lead]["y"][-1] = None
        if "ya" in items[lead]:
            items[lead]["ya"][-1] = None
    broken = dict(APPLE, items=items)
    assert R.rows_from(broken, "income-statement") is None
    assert R.rows_from(broken, "balance-sheet-statement") is not None and R.rows_from(broken, "cash-flow-statement") is not None
    # an older year without the leading lines is left out; the rest still stand
    before = R.rows_from(APPLE, "balance-sheet-statement")
    gone = APPLE["years"][-6]["fy"]
    assert str(gone) in {r["fiscalYear"] for r in before}
    items = json.loads(json.dumps(APPLE["items"]))
    items["assets"]["y"][-6] = None
    rows = R.rows_from(dict(APPLE, items=items), "balance-sheet-statement")
    assert len(rows) == len(before) - 1 and str(gone) not in {r["fiscalYear"] for r in rows}
    # too few years with the statement
    thin = json.loads(json.dumps(APPLE["items"]))
    for i in range(len(APPLE["years"]) - 2):
        thin["operating_cash_flow"]["y"][i] = None
    assert R.rows_from(dict(APPLE, items=thin), "cash-flow-statement") is None


# ------------------------------------------------------------------------------------------------- the reader every engine carries
def test_the_reader_hands_back_exactly_what_the_bank_kept():
    for ticker, doc in EVERY.items():
        for path in R.PATHS:
            for period, limit in (("annual", None), ("annual", 3), ("FY", 1), ("quarter", None), ("quarter", 8), ("Q2", None), ("q4", 2)):
                assert S.rows_from(doc, path, period, limit, ticker) == R.rows_from(doc, path, period, limit, ticker), (ticker, path, period, limit)
    assert tuple(S.rows_from(APPLE, "income-statement", "annual", 1)[0]) == R.COLUMNS["income-statement"]      # the paid source's columns, in its order
    assert S.rows_from(APPLE, "balance-sheet-statement", "annual", 2, "aapl")[0]["symbol"] == "AAPL"
    assert S.rows_from(dict(APPLE, ticker="GOOG"), "income-statement", "annual", 1, "GOOGL")[0]["symbol"] == "GOOGL"     # a share class reads its filer's document under its own name
    kept = APPLE["statements"]
    assert (kept["schema"], kept["mapping"], sorted(kept["columns"])) == (S.SCHEMA, R.VERSION, sorted(R.PATHS))
    assert all(isinstance(row, list) and len(row) == len(kept["columns"][p]) for p in R.PATHS for rows in kept[p].values() if rows for row in rows)


def test_the_reader_holds_no_mapping_and_guesses_nothing():
    text = (SHARED / "sec_statements.py").read_text(encoding="utf-8")
    assert "COLUMNS" not in text and "grossProfit" not in text and "import sec_statement_rows" not in text      # a better mapping never needs the fleet redeployed
    assert S.rows_from(BARE, "income-statement") is None                                       # built before the bank kept statements
    assert S.rows_from(None, "income-statement") is None and S.rows_from({}, "income-statement") is None
    assert S.rows_from(APPLE, "ratios") is None and S.rows_from(APPLE, "income-statement", "quarterly") is None and S.rows_from(APPLE, "income-statement", "ttm") is None
    assert S.rows_from(dict(APPLE, statements=dict(APPLE["statements"], schema="another")), "income-statement") is None
    lacking = dict(APPLE["statements"])
    lacking["income-statement"] = {"annual": None, "quarter": APPLE["statements"]["income-statement"]["quarter"]}     # the bank judged the yearly statement could not be made
    assert S.rows_from(dict(APPLE, statements=lacking), "income-statement", "annual") is None
    assert S.rows_from(dict(APPLE, statements=lacking), "income-statement", "quarter", 2) is not None
    crooked = json.loads(json.dumps(APPLE["statements"]))
    crooked["cash-flow-statement"]["annual"][3] = crooked["cash-flow-statement"]["annual"][3][:-1]                   # a row shorter than its columns
    assert S.rows_from(dict(APPLE, statements=crooked), "cash-flow-statement", "annual") is None
    assert S.rows_from(dict(APPLE, statements=dict(APPLE["statements"], columns={})), "income-statement") is None


def test_a_company_that_fell_behind_is_left_to_the_paid_bank():
    """Apple's newest year ends 26 September 2026 and its newest quarter the same day.  A company filing on time is
    never more than 465 days past its newest year, nor 200 days past its newest quarter."""
    assert S.rows_from(APPLE, "income-statement", "annual", 2, "AAPL", today="2026-12-07") is not None
    assert S.rows_from(APPLE, "income-statement", "annual", 2, "AAPL", today="2028-01-03") is not None        # 464 days
    assert S.rows_from(APPLE, "income-statement", "annual", 2, "AAPL", today="2028-01-05") is None            # 466 days: behind
    assert S.rows_from(APPLE, "balance-sheet-statement", "quarter", 4, "AAPL", today="2027-04-13") is not None     # 199 days
    assert S.rows_from(APPLE, "balance-sheet-statement", "quarter", 4, "AAPL", today="2027-04-15") is None         # 201 days
    assert S.rows_from(APPLE, "cash-flow-statement", "Q2", 1, "AAPL", today="2027-04-15") is None                  # judged on the newest quarter of all
    assert S.rows_from(APPLE, "income-statement", "annual", 2, "AAPL", today="words") is None
    assert S.rows_from(APPLE, "income-statement", "annual", 2, "AAPL") is not None                             # no day given: nothing is judged
    was = S.TODAY
    try:
        S.TODAY = "2028-06-01"
        assert S.rows("income-statement", "AAPL", limit=2, read_json=lambda key: APPLE) is None
        S.TODAY = "2026-12-07"
        assert len(S.rows("income-statement", "AAPL", limit=2, read_json=lambda key: APPLE)) == 2
    finally:
        S.TODAY = was


# ------------------------------------------------------------------------------------------------- the switch and the clock
def reader(objects):
    asked = []

    def read(key):
        asked.append(key)
        return objects.get(key)
    read.asked = asked
    return read


def test_the_switch_is_off_until_it_is_set_and_names_who_it_covers():
    S.forget()
    assert S.mode("justhodl-any", reader({})) == "off"                                    # no switch file
    S.forget()
    assert S.mode("justhodl-any", reader({S.SWITCH: b"not json"})) == "off"
    S.forget()
    assert S.mode("justhodl-any", reader({S.SWITCH: json.dumps({"statements": "off"}).encode()})) == "off"
    S.forget()
    everyone = reader({S.SWITCH: json.dumps({"statements": "first", "except": ["justhodl-left-out"]}).encode()})
    assert S.mode("justhodl-any", everyone) == "first" and S.mode("justhodl-left-out", everyone) == "off"
    assert everyone.asked == [S.SWITCH]                                                    # read once, remembered
    S.forget()
    few = reader({S.SWITCH: json.dumps({"statements": "first", "only": ["justhodl-first-in"]}).encode()})
    assert S.mode("justhodl-first-in", few) == "first" and S.mode("justhodl-any", few) == "off"
    S.forget()


def test_the_bank_stands_in_only_while_it_keeps_running():
    now = time.time()
    stamp = lambda days: datetime.fromtimestamp(now - days * 86400, timezone.utc).isoformat()      # noqa: E731
    S.forget()
    assert S.alive(reader({}), now) is False                                               # never ran
    S.forget()
    assert S.alive(reader({S.HEARTBEAT: json.dumps({"generated_at": stamp(0.5)}).encode()}), now) is True
    S.forget()
    assert S.alive(reader({S.HEARTBEAT: json.dumps({"generated_at": stamp(2.5)}).encode()}), now) is False
    S.forget()
    assert S.alive(reader({S.HEARTBEAT: json.dumps({"generated_at": "yesterday"}).encode()}), now) is False
    S.forget()
    held = reader({S.HEARTBEAT: json.dumps({"generated_at": stamp(0.1), "tickers": ["AAPL", "BRK-B"]}).encode()})
    assert S.tickers(held, now) == frozenset({"AAPL", "BRK-B"}) and S.tickers(held, now) is S.tickers(held, now)
    S.forget()
    assert S.tickers(reader({S.HEARTBEAT: json.dumps({"generated_at": stamp(0.1)}).encode()}), now) is None
    asked = []
    assert S.rows("income-statement", "TSM", read_json=lambda key: asked.append(key), known=frozenset({"AAPL"})) is None and asked == []       # a stranger costs no read
    assert S.rows("income-statement", "brk.b", read_json=lambda key: asked.append(key), known=frozenset({"BRK-B"})) is None and asked == [S.COMPANY % "BRK-B"]
    S.forget()


# ------------------------------------------------------------------------------------------------- through the door
class Bucket:
    def __init__(self):
        self.store, self.gets = {}, []

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key]), "Metadata": {}}


def paid_bank(s3, updated):
    """A small paid bank: three fiscal years of a US company and a foreign one, as the bulk year-files hold them."""
    R = fmp_bank.ROOT
    s3.store[R + "manifest.json"] = json.dumps({"updated_at": updated, "endpoints_served": ["income-statement-bulk"],
                                               "dated_keys": ["income-statement-bulk/%d/annual" % y for y in (2023, 2024, 2025)]}).encode()
    for y in (2023, 2024, 2025):
        s3.store[R + "income-statement-bulk/%d/annual.csv.gz" % y] = gzip.compress(
            ("symbol,date,period,revenue\nAAPL,%d-09-27,FY,%d\nFRGN,%d-12-31,FY,%d\n" % (y, y, y, y * 10)).encode())


def fresh(s3, switch=None, beat_age_days=0.2, held=("AAPL", "JPM"), docs=None):
    fmp_bank._S3 = s3
    fmp_bank._cache.clear()
    fmp_bank._TABLES.clear()
    fmp_bank._MISSING.clear()
    fmp_bank._EVICTED.clear()
    fmp_bank._OWN_SMALL.clear()
    for k in list(fmp_bank.STATS):
        fmp_bank.STATS[k] = 0
    fmp_bank.reset_last_answer()
    S.forget()
    fmp_bankfirst._reset_ctl(time.time())
    for k in fmp_bankfirst.STATS:
        fmp_bankfirst.STATS[k] = 0
    for ticker, doc in (docs or {"AAPL": APPLE, "JPM": BANKED}).items():
        s3.store[S.COMPANY % ticker] = gzip.compress(json.dumps(doc).encode())
    if switch is not None:
        s3.store[S.SWITCH] = json.dumps(switch).encode()
    if beat_age_days is not None:
        at = datetime.now(timezone.utc) - timedelta(days=beat_age_days)
        s3.store[S.HEARTBEAT] = json.dumps({"generated_at": at.isoformat(), "version": B.VERSION, "tickers": list(held)}).encode()


def install(calls):
    def provider(url, data=None, timeout=None, *a, **k):
        calls.append(url.full_url if isinstance(url, urllib.request.Request) else url)
        r = io.BytesIO(b'{"live": true}')
        r.__enter__ = lambda s=r: s
        r.__exit__ = lambda s=r, *x: None
        return r
    fmp_bankfirst.uninstall()
    urllib.request.urlopen = provider
    fmp_bankfirst.install()


def ask(query):
    with urllib.request.urlopen(STABLE + query + "&apikey=K") as response:
        return json.loads(response.read()), (response.headers.get("X-JH-Source") if hasattr(response, "headers") else None)


def test_with_the_switch_unset_nothing_changes():
    s3, calls = Bucket(), []
    fresh(s3)                                                                               # the documents are there; no switch file
    paid_bank(s3, datetime.now(timezone.utc).isoformat())
    install(calls)
    try:
        rows, source = ask("income-statement?symbol=AAPL&limit=3")
        assert [r["revenue"] for r in rows] == [2025, 2024, 2023] and source == "fmp-bank"       # the paid bank's rows, as before
        assert fmp_bankfirst.STATS["own"] == 0 and S.COMPANY % "AAPL" not in s3.gets            # the own bank was not opened
        assert ask("income-statement?symbol=AAPL&limit=40")[0] == {"live": True}                # a deep request is still the provider's
        assert fmp_bank.statements("income-statement", "AAPL", limit=2)[0]["revenue"] == 2025
    finally:
        fmp_bankfirst.uninstall()


def test_with_the_switch_set_a_us_company_is_answered_from_its_own_filings():
    s3, calls = Bucket(), []
    fresh(s3, switch={"statements": "first"})
    paid_bank(s3, datetime.now(timezone.utc).isoformat())
    install(calls)
    try:
        rows, source = ask("income-statement?symbol=AAPL&limit=3")
        own = S.rows_from(APPLE, "income-statement", "annual", 3, "AAPL")
        assert rows == own and source == "sec-fundamentals" and rows[0]["revenue"] > 10 ** 11
        assert fmp_bankfirst.STATS["own"] == 1 and fmp_bankfirst.STATS["hits"] == 1 and calls == []
        deep, source = ask("income-statement?symbol=AAPL&limit=40")                              # any depth: the bank holds every year filed
        assert len(deep) == len(APPLE["years"]) and source == "sec-fundamentals"
        quarters, _ = ask("balance-sheet-statement?symbol=AAPL&period=quarter&limit=6")
        assert [r["period"][0] for r in quarters] == ["Q"] * 6 and quarters == S.rows_from(APPLE, "balance-sheet-statement", "quarter", 6, "AAPL")
        flows, _ = ask("cash-flow-statement?symbol=JPM&period=annual&limit=2")
        assert flows == S.rows_from(BANKED, "cash-flow-statement", "annual", 2, "JPM")
        assert s3.gets.count(S.COMPANY % "AAPL") == 1                                           # one small read a company, whatever is asked of it
        # a request with no limit is still the provider's to size; a foreign filer is still the paid bank's
        assert ask("income-statement?symbol=AAPL")[0] == {"live": True}
        gets = len(s3.gets)
        foreign, source = ask("income-statement?symbol=FRGN&limit=2")
        assert [r["revenue"] for r in foreign] == [20250, 20240] and source == "fmp-bank"
        assert S.COMPANY % "FRGN" not in s3.gets[gets:]                                         # not among the companies held: no read of the own bank
        assert fmp_bankfirst.STATS["own"] == 4
        # the reader engines call directly
        assert fmp_bank.statements("income-statement", "AAPL", period="quarter", limit=4) == S.rows_from(APPLE, "income-statement", "quarter", 4, "AAPL")
        chosen = fmp_bank.statements("income-statement", "AAPL", years=[2024, 2022])
        assert [r["fiscalYear"] for r in chosen] == ["2024", "2022"]
        assert fmp_bank.statements("income-statement", "FRGN", limit=1)[0]["revenue"] == 20250
        assert fmp_bank.own_has("balance-sheet-statement", "AAPL", "quarter") is True and fmp_bank.own_has("income-statement", "FRGN") is False
        assert fmp_bank.own_statements("income-statement", "AAPL", period="quarterly", limit=2) is None        # not a period the paid source names
        assert [r["period"] for r in fmp_bank.own_statements("income-statement", "AAPL", period="q3", limit=2)] == ["Q3", "Q3"]
        assert fmp_bank.own_statements("ratios", "AAPL", limit=2) is None and fmp_bank.own_statements("income-statement", "", limit=2) is None
        assert fmp_bank.STATS["own_bank_hits"] >= 6 and fmp_bank.STATS.get("own_bank_errors", 0) == 0
    finally:
        fmp_bankfirst.uninstall()


def test_the_switch_can_cover_a_few_engines_first():
    was = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        for name, expected in (("justhodl-first-in", "sec-fundamentals"), ("justhodl-not-yet", "fmp-bank")):
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = name
            s3, calls = Bucket(), []
            fresh(s3, switch={"statements": "first", "only": ["justhodl-first-in"]})
            paid_bank(s3, datetime.now(timezone.utc).isoformat())
            install(calls)
            try:
                assert ask("income-statement?symbol=AAPL&limit=3")[1] == expected, name
            finally:
                fmp_bankfirst.uninstall()
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-left-out"
        s3, calls = Bucket(), []
        fresh(s3, switch={"statements": "first", "except": ["justhodl-left-out"]})
        paid_bank(s3, datetime.now(timezone.utc).isoformat())
        install(calls)
        try:
            assert ask("income-statement?symbol=AAPL&limit=3")[1] == "fmp-bank"
        finally:
            fmp_bankfirst.uninstall()
    finally:
        if was is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = was


def test_inside_a_bank_the_own_statements_never_answer():
    """A stand-in must never be filed as the provider's own bytes: the banks that keep the paid source's statements,
    and the banks the own statements are made from, always get the paid bank's rows."""
    assert {"justhodl-fmp-bank", "justhodl-fmp-walker", "justhodl-bank-histories", "justhodl-fundamentals-history", "justhodl-sec-ratios"} <= fmp_bank.OWN_NEVER_IN
    assert fmp_bankfirst.NEVER_INSTALL_IN - {"justhodl-nothing"} <= fmp_bank.OWN_NEVER_IN            # wherever the door is never installed, the reader refuses too
    was = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        for name in ("justhodl-bank-histories", "justhodl-fmp-bank"):
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = name
            s3 = Bucket()
            fresh(s3, switch={"statements": "first"})
            paid_bank(s3, datetime.now(timezone.utc).isoformat())
            assert fmp_bank.own_statements("income-statement", "AAPL", limit=3) is None, name
            assert [r["revenue"] for r in fmp_bank.statements("income-statement", "AAPL", limit=3)] == [2025, 2024, 2023], name
            assert S.COMPANY % "AAPL" not in s3.gets and S.SWITCH not in s3.gets, name                      # not even asked
    finally:
        if was is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = was


def test_a_silent_bank_or_an_old_document_hands_back_to_the_paid_bank():
    for case in ("silent", "old-version", "never-ran"):
        s3, calls = Bucket(), []
        fresh(s3, switch={"statements": "first"}, beat_age_days={"silent": 3.0, "never-ran": None}.get(case, 0.2),
              docs={"AAPL": BARE} if case == "old-version" else None)
        paid_bank(s3, datetime.now(timezone.utc).isoformat())
        install(calls)
        try:
            rows, source = ask("income-statement?symbol=AAPL&limit=3")
            assert [r["revenue"] for r in rows] == [2025, 2024, 2023] and source == "fmp-bank", case
            assert fmp_bankfirst.STATS["own"] == 0, case
        finally:
            fmp_bankfirst.uninstall()


def test_an_own_bank_miss_never_passes_for_the_paid_banks_freshness():
    """The own bank opens a document, cannot stand in, and the paid bank answers: the answer's freshness is the paid
    bank's own (three days old here -> the provider), never the own document's."""
    s3, calls = Bucket(), []
    fresh(s3, switch={"statements": "first"}, docs={"AAPL": BARE})
    paid_bank(s3, (datetime.now(timezone.utc) - timedelta(days=3)).isoformat())
    install(calls)
    try:
        assert ask("income-statement?symbol=AAPL&limit=3")[0] == {"live": True}
        assert fmp_bankfirst.STATS["stale"] == 1 and fmp_bankfirst.STATS["own"] == 0 and len(calls) == 1
        fmp_bank.reset_last_answer()
        assert fmp_bank.own_has("income-statement", "AAPL") is False and fmp_bank.last_answer()["key"] is None      # a question leaves no answer behind
    finally:
        fmp_bankfirst.uninstall()


def test_only_the_bank_its_readers_and_the_door_name_the_banks_folder():
    allowed = {"fundamentals_read.py", "sec_statements.py", "fmp_bank.py"}
    for path in sorted(SHARED.glob("*.py")):
        if path.name not in allowed:
            assert "data/warm/fundamentals-history" not in path.read_text(encoding="utf-8", errors="replace"), path.name
    for name in ("sec_statements.py", "sec_statement_rows.py"):
        text = (SHARED / name).read_text(encoding="utf-8")
        assert "boto3" not in text and "urllib" not in text, name                           # no network of its own
        assert chr(64) not in text, name


def test_the_mapping_is_imported_by_the_bank_alone():
    """Engines read what the bank kept; none carries its own way of making a statement, so there is one mapping."""
    importers = []
    for path in sorted((ROOT / "aws" / "lambdas").glob("*/source/*.py")):
        text = path.read_text(encoding="utf-8", errors="replace")
        if __import__("re").search(r"^\s*(import sec_statement_rows|from sec_statement_rows)", text, __import__("re").M):
            importers.append(path.parts[-3])
    assert sorted(set(importers)) == ["justhodl-fundamentals-history"]
    for name in ("fmp_bank.py", "fmp_bankfirst.py", "sec_statements.py", "fundamentals_read.py"):
        assert "sec_statement_rows" not in (SHARED / name).read_text(encoding="utf-8").replace("aws/shared/sec_statement_rows", ""), name
