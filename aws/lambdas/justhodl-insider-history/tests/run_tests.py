"""justhodl-insider-history: reading a quarter's Forms 3/4/5 zip, the feed's later days, the merge and the documents.
The zip is built here in the SEC's own column layout (the header rows ops 7940 read from 2026q3_form345.zip)."""
from datetime import datetime, timezone
from pathlib import Path
import io
import sys
import unittest
import zipfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))
import lambda_function as E  # noqa: E402

SUB = ("ACCESSION_NUMBER\tFILING_DATE\tPERIOD_OF_REPORT\tDATE_OF_ORIG_SUB\tNO_SECURITIES_OWNED\tNOT_SUBJECT_SEC16\t"
       "FORM3_HOLDINGS_REPORTED\tFORM4_TRANS_REPORTED\tDOCUMENT_TYPE\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\tREMARKS\tAFF10B5ONE")
OWN = ("ACCESSION_NUMBER\tRPTOWNERCIK\tRPTOWNERNAME\tRPTOWNER_RELATIONSHIP\tRPTOWNER_TITLE\tRPTOWNER_TXT\tRPTOWNER_STREET1\t"
       "RPTOWNER_STREET2\tRPTOWNER_CITY\tRPTOWNER_STATE\tRPTOWNER_ZIPCODE\tRPTOWNER_STATE_DESC\tFILE_NUMBER")
NDT_COLS = ("ACCESSION_NUMBER NONDERIV_TRANS_SK SECURITY_TITLE SECURITY_TITLE_FN TRANS_DATE TRANS_DATE_FN DEEMED_EXECUTION_DATE "
            "DEEMED_EXECUTION_DATE_FN TRANS_FORM_TYPE TRANS_CODE EQUITY_SWAP_INVOLVED EQUITY_SWAP_TRANS_CD_FN TRANS_TIMELINESS "
            "TRANS_TIMELINESS_FN TRANS_SHARES TRANS_SHARES_FN TRANS_PRICEPERSHARE TRANS_PRICEPERSHARE_FN TRANS_ACQUIRED_DISP_CD "
            "TRANS_ACQUIRED_DISP_CD_FN SHRS_OWND_FOLWNG_TRANS SHRS_OWND_FOLWNG_TRANS_FN VALU_OWND_FOLWNG_TRANS "
            "VALU_OWND_FOLWNG_TRANS_FN DIRECT_INDIRECT_OWNERSHIP DIRECT_INDIRECT_OWNERSHIP_FN NATURE_OF_OWNERSHIP NATURE_OF_OWNERSHIP_FN").split()


def ndt(acc, d, code, sh, px, ad):
    row = {c: "" for c in NDT_COLS}
    row.update({"ACCESSION_NUMBER": acc, "TRANS_DATE": d, "TRANS_CODE": code, "TRANS_SHARES": sh,
                "TRANS_PRICEPERSHARE": px, "TRANS_ACQUIRED_DISP_CD": ad, "SECURITY_TITLE": "Common Stock"})
    return "\t".join(row[c] for c in NDT_COLS)


def quarter_zip():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("SUBMISSION.tsv", "\n".join([SUB,
            "A1\t02-SEP-2026\t\t\t0\t0\t0\t1\t4\t320193\tApple Inc.\tAAPL\t\t0",
            "A2\t03-SEP-2026\t\t\t0\t0\t0\t1\t4\t320193\tApple Inc.\tAAPL\t\t",
            "A3\t10-SEP-2026\t\t\t0\t0\t0\t1\t4\t1000\tTiny Co\tTINY\t\t1",
            "A4\t11-SEP-2026\t\t\t0\t0\t0\t1\t4\t1000\tTiny Co\tTINY\t\t"]) + "\n")
        z.writestr("REPORTINGOWNER.tsv", "\n".join([OWN,
            "A1\t11\tCOOK TIMOTHY\tDirector,Officer\tChief Executive Officer\t\t\t\t\t\t\t\t",
            "A2\t12\tLEVINSON ART\tDirector\t\t\t\t\t\t\t\t\t",
            "A2\t13\tLEVINSON TRUST\tDirector\t\t\t\t\t\t\t\t\t",
            "A3\t14\tSELLER ONE\tOfficer\tCFO\t\t\t\t\t\t\t\t",
            "A4\t15\tBIG HOLDER\tTenPercentOwner\t\t\t\t\t\t\t\t\t"]) + "\n")
        z.writestr("NONDERIV_TRANS.tsv", "\n".join([NDT_COLS and "\t".join(NDT_COLS),
            ndt("A1", "01-SEP-2026", "P", "1000", "200.0", "A"),
            ndt("A1", "01-SEP-2026", "M", "5000", "10.0", "A"),          # option exercise: not counted
            ndt("A2", "02-SEP-2026", "P", "500", "201.0", "A"),
            ndt("A3", "09-SEP-2026", "S", "2000", "5.0", "D"),
            ndt("A4", "10-SEP-2026", "P", "10", "0", "A"),               # no price: dropped
            ndt("A4", "29-JUN-2026", "P", "100", "4.0", "A")]) + "\n")   # late filing for June
    return buf.getvalue()


NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
FEED = [("2026-11-02", [
    {"symbol": "AAPL", "filingDate": "2026-11-02 10:00:00", "transactionDate": "2026-10-30", "reportingCik": "0000000011",
     "companyCik": "0000320193", "transactionType": "S-Sale", "securitiesTransacted": 100, "price": 250,
     "reportingName": "Cook Timothy", "typeOfOwner": "director, officer: Chief Executive Officer", "acquisitionOrDisposition": "D",
     "formType": "4", "url": "https://www.sec.gov/x/1"},
    {"symbol": "AAPL", "filingDate": "2026-11-02", "transactionDate": "2026-10-30", "reportingCik": "11", "companyCik": "320193",
     "transactionType": "S-Sale", "securitiesTransacted": 100, "price": 250, "reportingName": "Cook Timothy",
     "acquisitionOrDisposition": "D", "formType": "4", "url": "https://www.sec.gov/x/1"},             # repeated line
    {"symbol": "TINY", "filingDate": "2026-09-20", "transactionDate": "2026-09-19", "reportingCik": "99", "companyCik": "1000",
     "transactionType": "P-Purchase", "securitiesTransacted": 10, "price": 3, "formType": "4"},       # before the quarter's end
    {"symbol": "TINY", "filingDate": "2026-11-03", "transactionDate": "2026-11-01", "reportingCik": "98", "companyCik": "1000",
     "transactionType": "A-Award", "securitiesTransacted": 10, "price": 3, "formType": "4"}])]


class T(unittest.TestCase):
    def test_dates_and_roles(self):
        self.assertEqual(E.sec_date("29-SEP-2026"), "2026-09-29")
        self.assertEqual(E.sec_date("2026-09-29 10:00:00"), "2026-09-29")
        self.assertIsNone(E.sec_date("garbage"))
        self.assertEqual(E.role_of("Director,Officer", "Chief Executive Officer"), "ceo")
        self.assertEqual(E.role_of("officer: CFO"), "cfo")
        self.assertEqual(E.role_of("TenPercentOwner"), "owner10")
        self.assertEqual(E.role_of("director"), "director")
        self.assertEqual(E.clean_ticker("brk/b"), "BRK.B")
        self.assertEqual(E.clean_ticker("NONE"), "")

    def test_zip(self):
        recs = list(E.transactions_from_zip(quarter_zip()))
        self.assertEqual(len(recs), 4)
        sides = sorted((r[0], r[1], round(r[2])) for r in recs)
        self.assertEqual(sides, [("2026-06-29", "B", 400), ("2026-09-01", "B", 200000), ("2026-09-02", "B", 100500), ("2026-09-09", "S", 10000)])
        a1 = next(r for r in recs if r[0] == "2026-09-01")
        self.assertEqual((a1[4], a1[5], a1[9], a1[10]), ("320193", "AAPL", "ceo", False))
        self.assertTrue(next(r for r in recs if r[1] == "S")[10])

    def test_feed(self):
        recs = list(E.transactions_from_feed(FEED, "2026-09-30"))
        self.assertEqual(len(recs), 1)
        self.assertEqual((recs[0][1], recs[0][4], recs[0][9]), ("S", "320193", "ceo"))

    def test_build(self):
        q = E.aggregate(E.transactions_from_zip(quarter_zip()), "2025-11-01")
        self.assertEqual(q["monthly"]["2026-09"]["buyers"], 2)
        self.assertEqual(q["monthly"]["2026-09"]["ceo_cfo_buyers"], 1)
        self.assertEqual(q["monthly"]["2026-09"]["plan_s"], 10000)
        f = E.aggregate(E.transactions_from_feed(FEED, "2026-09-30"), "2025-11-01")
        m = E.merge([q, f])
        self.assertEqual(m["issuers"]["320193"]["q"]["2026Q3"][0], 300500)
        self.assertEqual(m["issuers"]["320193"]["q"]["2026Q4"][1], 25000)
        doc = E.build(m, NOW, {"AAPL"}, {"first_quarter": "2026q3", "last_quarter": "2026q3", "feed": {"days_banked": 1}})
        self.assertEqual(doc["monthly_columns"][0], "month")
        self.assertEqual([r[0] for r in doc["monthly"]], ["2026-06", "2026-09", "2026-10"])
        self.assertEqual(doc["top_buys_90d"][0]["ticker"], "S&P 500")
        self.assertEqual(doc["last_90_days"]["sellers"], 1)
        rows, docs = E.stock_docs(m, NOW, {"AAPL"})
        self.assertEqual(rows[0][0], "AAPL")
        self.assertEqual(docs["AAPL"]["quarterly"][0][0], "2026Q3")
        self.assertEqual(docs["AAPL"]["transactions"][0][1], "sell")
        self.assertTrue(docs["AAPL"]["sp500"])

    def test_drop_typos(self):
        rec = lambda val, sh, sym="LOOP", d="2026-11-25": (d, "B", val, sh, "1504678", sym, "Loop", "o1", "X", "director", None, d)
        rows = [rec(3226449, 15893835), rec(121021, 596165), rec(41720, 350000), rec(3226448505, 15893835)]
        kept, dropped = E.drop_typos(rows)
        self.assertEqual(dropped, 1)
        self.assertTrue(all(r[2] < 1e7 for r in kept))
        kept, dropped = E.drop_typos([rec(5e8, 1e6, "TINY")], {"TINY": 1e8}, "2024-01-01")
        self.assertEqual((len(kept), dropped), (0, 1))
        kept, dropped = E.drop_typos([rec(5e8, 1e6, "TINY", "2010-01-04")], {"TINY": 1e8}, "2024-01-01")
        self.assertEqual((len(kept), dropped), (1, 0))


if __name__ == "__main__":
    r = unittest.main(exit=False, verbosity=1).result
    sys.exit(0 if r.wasSuccessful() else 1)
