"""The shared reader of the fundamentals history and the bank behind it (2026-12-07).

The owner, 2026-12-06: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.

justhodl-fundamentals-history reads the SEC company-facts documents the warehouse already keeps and writes one
history a company (fiscal years and quarters, each figure as first filed and as it stands now).
aws/shared/fundamentals_read.py is the one reader of it.  These are source-level and arithmetic facts; the engine's
own tests hold its builder and its run.
"""
import gzip
import io
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
BANK = ROOT / "aws" / "lambdas" / "justhodl-fundamentals-history"
for path in (SHARED, BANK / "source"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
import fundamentals_read as R  # noqa: E402
import fh_build as B  # noqa: E402
import lambda_function as L  # noqa: E402

FACTS = json.loads(gzip.decompress((BANK / "tests" / "fixtures" / "company-facts.json.gz").read_bytes()))
APPLE = B.build(FACTS["AAPL"], "AAPL", "2026-12-07T08:10:00+00:00")[0]
BANKED = B.build(FACTS["JPM"], "JPM", "2026-12-07T08:10:00+00:00")[0]


class Bucket:
    def __init__(self, objects=None):
        self.objects, self.keys = objects or {}, []

    def get_object(self, Bucket, Key):
        self.keys.append(Key)
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}


def pack(doc):
    return gzip.compress(json.dumps(doc).encode())


def test_the_reader_and_the_bank_name_the_same_places():
    assert (R.COMPANY, R.PANEL, R.DOCUMENT, R.SCHEMA, R.PAGE) == (L.TICKER, L.PANEL, L.DOCUMENT, B.SCHEMA, L.PAGE)
    assert R.spell("brk.b") == "BRK-B" and R.spell(" aapl ") == "AAPL"


def test_a_company_is_loaded_by_its_ticker_and_a_stranger_is_none():
    s3 = Bucket({R.COMPANY % "AAPL": pack(APPLE), R.COMPANY % "BRK-B": pack(dict(APPLE, ticker="BRK-B")), R.COMPANY % "BAD": pack({"schema": "something-else"})})
    assert R.load(s3, "b", "aapl")["ticker"] == "AAPL"
    assert R.load(s3, "b", "BRK.B")["ticker"] == "BRK-B"
    assert R.load(s3, "b", "NOPE") is None and R.load(s3, "b", "BAD") is None
    assert R.parse(b"not json") is None and R.parse(None) is None and R.parse({"schema": R.SCHEMA}) is None
    assert s3.keys[0] == "data/warm/fundamentals-history/t/AAPL.json.gz"


def test_a_line_as_it_stands_now_and_as_first_filed():
    years = [y["fy"] for y in R.places(APPLE)]
    i = years.index(2012)
    assert R.column(APPLE, "eps_diluted", "y", "first")[i] == 44.15           # what the market was told
    assert R.column(APPLE, "eps_diluted")[i] == 1.5775                        # on today's shares, after 7-for-1 and 4-for-1
    assert R.column(APPLE, "revenue")[years.index(2022)] == 394328000000
    assert R.column(APPLE, "no_such_line") == [None] * len(years)
    assert R.metric(APPLE, "gross_margin_pct")[-1] == 48.79
    assert R.metric(APPLE, "no_such_metric") == [None] * len(years)
    quarters = [(q["fy"], q["q"]) for q in R.places(APPLE, "q")]
    assert quarters.index((2025, 4)) in R.worked_out(APPLE, "revenue", "q")   # the year less nine months
    assert quarters.index((2025, 1)) not in R.worked_out(APPLE, "revenue", "q")


def test_what_was_known_on_a_day_hides_what_was_filed_later():
    assert R.known([44.15, "2012-10-31", 6.31, "2014-10-27"], "2012-10-30") is None
    assert R.known([44.15, "2012-10-31", 6.31, "2014-10-27"], "2013-06-01") == 44.15
    assert R.known([44.15, "2012-10-31", 6.31, "2014-10-27"], "2014-10-27") == 6.31
    assert R.known(None, "2020-01-01") is None
    before = R.as_of(APPLE, "2012-10-30")                                      # the day before the 10-K for fiscal 2012
    assert (before["fy"], before["end"]) == (2011, "2011-09-24")
    on = R.as_of(APPLE, "2012-10-31")
    assert (on["fy"], on["filed"], on["lines"]["eps_diluted"], on["lines"]["revenue"]) == (2012, "2012-10-31", 44.15, 156508000000)
    later = R.as_of(APPLE, "2015-01-01")
    assert later["fy"] == 2014
    quarter = R.as_of(APPLE, "2025-02-15", "q")
    assert (quarter["fy"], quarter["q"], quarter["lines"]["revenue"]) == (2025, 1, 124300000000)
    assert R.as_of(APPLE, "2001-01-01") is None


def test_growth_over_years_and_the_brief():
    col = R.column(APPLE, "revenue")
    assert col[-6] == 365817000000                                             # fiscal 2021
    assert R.growth(APPLE, "revenue", 5) == round(100 * ((col[-1] / col[-6]) ** 0.2 - 1), 2)
    assert R.growth(APPLE, "revenue", 40) is None
    b = R.brief(APPLE)
    assert (b["ticker"], b["fiscal_years"], b["first_fiscal_year"], b["newest_fiscal_year"], b["splits"]) == ("AAPL", 20, 2007, 2026, 2)
    assert b["page"] == "/fundamentals-history.html?ticker=AAPL" and b["source"] == R.SOURCE
    assert b["gross_margin_pct"] == 48.79 and b["revenue_growth_10y_pct"] is not None
    assert "AAPL: 20 fiscal years from 2007" in R.headline(APPLE)
    assert R.brief(None) is None and R.headline(None) is None
    assert R.brief(BANKED)["gross_margin_pct"] is None                         # a bank files no cost of revenue: nothing is made up


def test_the_table_of_years_for_screens():
    rows = {"AAPL": B.panel_row(APPLE), "JPM": B.panel_row(BANKED)}
    s3 = Bucket({R.PANEL: pack({"schema": "fundamentals-history-panel.v1", "tickers": rows})})
    got = R.panel(s3, "b")
    assert sorted(got) == ["AAPL", "JPM"]
    i = R.year_known(got["AAPL"], "2012-10-30")
    assert got["AAPL"]["fy"][i] == 2011                                        # fiscal 2012 was filed a day later
    assert got["AAPL"]["fy"][R.year_known(got["AAPL"], "2026-12-07")] == 2026
    assert R.year_known(got["AAPL"], "2000-01-01") is None
    assert R.panel_growth(got["AAPL"], "revenue", 5) == R.growth(APPLE, "revenue", 5)
    assert R.panel_growth(got["AAPL"], "revenue", 5, at=i) is None             # five years before fiscal 2011 is not held
    j = R.year_known(got["AAPL"], "2014-10-26")                                # the day before the 10-K for fiscal 2014
    assert got["AAPL"]["fy"][j] == 2013 and R.panel_growth(got["AAPL"], "revenue", 5, at=j) == round(100 * ((170910000000 / 37491000000) ** 0.2 - 1), 2)
    assert R.panel_growth(got["AAPL"], "revenue", 99) is None
    place = got["AAPL"]["fy"].index(2012)
    assert (got["AAPL"]["eps_diluted"][place], R.panel_first(got["AAPL"], "eps_diluted")[place]) == (1.5775, 44.15)     # today's shares; as the market was told
    assert R.panel_first(got["AAPL"], "revenue")[got["AAPL"]["fy"].index(2009)] == 36537000000                         # before the January 2010 restatement
    assert R.panel_first(got["JPM"], "no_such_line") == []
    assert R.panel(Bucket(), "b") == {} and R.index(Bucket(), "b") is None


def test_nobody_else_names_the_banks_folder_and_no_engine_reads_it_yet():
    """The bank's folder belongs to the bank and its reader.  Until an engine is switched on purpose, none imports the
    reader: the day one does, it is added here by name."""
    importers = []
    for path in sorted((ROOT / "aws" / "lambdas").glob("*/source/*.py")):
        engine = path.parts[-3]
        text = path.read_text(encoding="utf-8", errors="replace")
        # 2026-12-17: justhodl-factor-model reads the as-filed panel on purpose (point-in-time book, earnings, cash flow)
        # 2026-12-23: justhodl-debt-due reads each company's quarters on purpose (debt due within a year, cash and operating
        # cash flow as first filed and from the day filed, for the squeeze test)
        # 2026-12-23: justhodl-value-bands reads each company's quarters on purpose (earnings, sales, cash flow as first filed)
        # 2026-12-24: justhodl-investor-styles reads years and quarters on purpose (every figure from the day after it was filed)
        if engine not in ("justhodl-fundamentals-history", "justhodl-stock-compare", "justhodl-factor-model", "justhodl-debt-due",
                          "justhodl-value-bands", "justhodl-investor-styles"):
            assert "data/warm/fundamentals-history" not in text, engine
        if re.search(r"^\s*(import fundamentals_read|from fundamentals_read)", text, re.M):
            importers.append(engine)
    # 2026-12-13: justhodl-stock-compare reads share counts, sales and earnings through the reader on purpose
    # 2026-12-16: justhodl-buyback-heat reads yearly share counts and buyback lines through the reader on purpose
    assert importers == ["justhodl-buyback-heat", "justhodl-stock-compare"]
    # 2026-12-07, "Everything should read the new bank": the statements in the paid source's shape (sec_statements) and
    # the bank reader that asks it first (fmp_bank) name the folder too; tests/deployment/test_sec_statements.py holds them
    for path in sorted(SHARED.glob("*.py")):
        if path.name not in ("fundamentals_read.py", "sec_statements.py", "fmp_bank.py"):
            assert "data/warm/fundamentals-history" not in path.read_text(encoding="utf-8", errors="replace"), path.name


def test_the_bank_asks_no_provider_and_keeps_no_number_of_a_filer():
    source = (BANK / "source" / "lambda_function.py").read_text() + (BANK / "source" / "fh_build.py").read_text()
    for word in ("urllib", "requests", "http.client", "sec.gov", "financialmodelingprep", "managed_secret", "edgar"):
        assert word not in source, word
    text = json.dumps(APPLE)
    assert not re.search(r"\b\d{10}-\d{2}-\d{6}\b", text) and "accn" not in text and "\"cik\"" not in text
    reader = (SHARED / "fundamentals_read.py").read_text()
    assert "xbrl-raw" not in reader and "urllib" not in reader
