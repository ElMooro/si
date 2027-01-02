"""Tests for justhodl-leverage-pulse: reading FINRA's workbook (dated and undated), lining months up with the bank,
the margin summary, picking 3x funds, flows, returns and baskets, and the handler on an in-memory bucket.
Deployed first on 2026-12-13. Run: python run_tests.py"""
import io
import json
import os
import sys
import unittest
import zipfile
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lp_core as C  # noqa: E402
import lambda_function as L  # noqa: E402


def xlsx(rows, inline_dates=True):
    """A tiny workbook: column A the month (inline text or nothing), C the debit balance."""
    cells = []
    for i, (label, v) in enumerate(rows, start=2):
        a = '<c r="A%d" t="inlineStr"><is><t>%s</t></is></c>' % (i, label) if (label and inline_dates) else ""
        cells.append('<row r="%d">%s<c r="C%d"><v>%s</v></c><c r="D%d"><v>%s</v></c></row>' % (i, a, i, v, i, int(v * 0.15)))
    sheet = '<worksheet><sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>Month/Year</t></is></c></row>%s</sheetData></worksheet>' % "".join(cells)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("xl/worksheets/sheet1.xml", sheet)
    return buf.getvalue()


def months_back(top, n):
    out = [top]
    for _ in range(n - 1):
        out.append(C.shift_month(out[-1], -1))
    return out


def debit(i):
    return 1_400_000 - i * 3_000 + (i % 7) * 500


class FinraTests(unittest.TestCase):
    def test_dated_inline_cells(self):
        ms = months_back("2026-11", 40)
        names = [datetime.strptime(m, "%Y-%m").strftime("%b-%y") for m in ms]
        rows = C.xlsx_rows(xlsx(list(zip(names, [debit(i) for i in range(40)]))))
        got, how = C.finra_months(rows)
        self.assertEqual(how, "dated")
        self.assertEqual(len(got), 40)
        self.assertEqual(got["2026-11"], debit(0))
        self.assertEqual(got[ms[-1]], debit(39))

    def test_undated_lined_up_with_bank(self):
        ms = months_back("2026-11", 60)
        rows = C.xlsx_rows(xlsx([("", debit(i)) for i in range(60)], inline_dates=False))
        anchor = {ms[i]: debit(i) for i in range(19)}
        got, how = C.finra_months(rows, anchor)
        self.assertIn("lined up", how)
        self.assertEqual(len(got), 60)
        self.assertEqual(got[ms[59]], debit(59))

    def test_undated_refuses_a_mismatch(self):
        ms = months_back("2026-11", 60)
        rows = C.xlsx_rows(xlsx([("", debit(i)) for i in range(60)], inline_dates=False))
        anchor = {ms[i]: debit(i) + 5000 for i in range(19)}
        got, how = C.finra_months(rows, anchor)
        self.assertEqual(got, {})

    def test_month_tokens(self):
        self.assertEqual(C.month_of("Nov-26"), "2026-11")
        self.assertEqual(C.month_of("January 1997"), "1997-01")
        self.assertEqual(C.month_of("2026-10"), "2026-10")
        self.assertEqual(C.month_of("46327"), "2026-11")


class MarginTests(unittest.TestCase):
    def test_summary(self):
        hist, v = {}, 200_000.0
        m = "1997-01"
        while m <= "2026-11":
            hist[m] = v
            v *= 1.006
            m = C.shift_month(m, 1)
        hist["2000-03"] = hist["2000-03"] * 1.6
        s = C.margin_summary(hist)
        self.assertEqual(s["month"], "2026-11")
        self.assertEqual(s["since"], "1997-01")
        self.assertAlmostEqual(s["yoy_pct"], round((1.006 ** 12 - 1) * 100, 1), places=1)
        self.assertEqual(s["pace"], "growing at a steady pace")
        self.assertTrue(any(p["month"] == "2000-03" for p in s["peaks"]))
        self.assertTrue(s["why"][0].startswith("Margin debt $"))
        self.assertEqual(len(s["series"]), len(hist))

    def test_too_short(self):
        self.assertIsNone(C.margin_summary({"2026-11": 1}))


ETF_DOC = {
    "as_of": "2026-12-11",
    "columns": ["t", "n", "lev", "bear", "aum", "w1", "w5", "w20", "w60", "p20", "cls", "cat"],
    "rows": [
        ["TQQQ", "ProShares UltraPro QQQ", True, None, 28e9, 4e8, 4e8, 2e9, None, 7.0, "equity", "index"],
        ["SOXL", "Direxion Daily Semiconductors Bull 3X ETF", True, None, 14e9, 1e8, 1e8, 1.7e9, None, 9.0, "equity", "sector"],
        ["QLD", "ProShares Ultra QQQ", True, None, 11e9, 1e8, 1e8, 1e8, None, 1.0, "equity", "index"],
        ["SQQQ", "ProShares UltraPro Short QQQ", True, True, 1.5e9, -2e7, -2e7, -4e8, None, -20.0, "equity", "index"],
        ["SPXS", "Direxion Daily S&P 500 Bear 3X ETF", True, None, 0.3e9, 0, 0, -7e7, None, -20.0, "equity", "index"],
        ["SPY", "SPDR S&P 500 ETF Trust", False, None, 600e9, 1e9, 1e9, 1e9, None, 0.1, "equity", "index"],
    ],
}


def price_bars(start, n, daily):
    d, v, out = date.fromisoformat(start), 100.0, []
    for i in range(n):
        out.append([(d + timedelta(days=i)).isoformat(), round(v, 4)])
        v *= 1 + daily
    return out


class FundTests(unittest.TestCase):
    def test_pick_three_x(self):
        f = C.three_x_funds(ETF_DOC)
        self.assertEqual([x["t"] for x in f], ["TQQQ", "SOXL", "SQQQ", "SPXS"])
        self.assertEqual({x["t"]: x["side"] for x in f}["SPXS"], "bear")
        self.assertEqual(f[0]["m1"], 2e9)

    def test_flow_sums(self):
        s = C.flow_sums(C.three_x_funds(ETF_DOC))
        self.assertEqual(s["bull"]["m1_m"], 3700.0)
        self.assertEqual(s["bear"]["m1_m"], -470.0)
        self.assertEqual(s["bull_minus_bear"]["m1_m"], 4170.0)
        self.assertEqual(s["bull"]["aum_b"], 42.0)

    def test_returns_and_basket(self):
        b = price_bars("2025-01-01", 500, 0.001)
        r = C.returns(b)
        self.assertAlmostEqual(r["d1"], 0.1, places=1)
        self.assertGreater(r["y1"], 40)
        funds = C.three_x_funds(ETF_DOC)
        perf = {"TQQQ": {"m1": 10.0}, "SOXL": {"m1": 4.0}, "SQQQ": {"m1": -9.0}}
        bb = C.basket(perf, funds, "bull")
        self.assertAlmostEqual(bb["m1"], round((10 * 28 + 4 * 14) / 42, 1))
        self.assertEqual(C.basket(perf, funds, "bear")["m1"], -9.0)

    def test_build(self):
        hist = {}
        m, v = "2020-01", 500_000.0
        while m <= "2026-11":
            hist[m] = v
            v *= 1.01
            m = C.shift_month(m, 1)
        perf = {"TQQQ": dict(C.returns(price_bars("2025-01-01", 500, 0.002)), last=1.0, asOf="2026-05-15")}
        doc = L.build(hist, ETF_DOC, perf, now=datetime(2026, 12, 13, tzinfo=timezone.utc))
        self.assertEqual(doc["three_x"]["lean"], "piling into bull funds")
        self.assertIn("Margin debt $", doc["headline"])
        self.assertEqual(doc["three_x"]["top_bull"][0]["t"], "TQQQ")
        self.assertIn("perf", doc["three_x"]["top_bull"][0])
        json.dumps(doc, allow_nan=False)
        row = L.history_row(doc)
        self.assertEqual(row["d"], "2026-12-13")


class HandlerTests(unittest.TestCase):
    def test_handler_in_memory(self):
        store = {L.ETFS: json.dumps(ETF_DOC).encode(),
                 L.OLD_BANK: json.dumps({C.shift_month("2026-11", -i): 1_000_000 + i for i in range(30)}).encode()}

        class Body:
            def __init__(self, b):
                self.b = b

            def read(self):
                return self.b

        class S3:
            def get_object(self, Bucket, Key):
                if Key in store:
                    return {"Body": Body(store[Key])}
                raise KeyError(Key)

            def put_object(self, Bucket, Key, Body, **kw):
                store[Key] = Body

        import types
        boto3 = types.ModuleType("boto3")
        boto3.client = lambda name: S3()
        sys.modules["boto3"] = boto3
        L.finra_live = lambda anchor, log=print: ({}, "test: no network", None)
        L.prices = lambda tickers, log=print: ({"TQQQ": dict(C.returns(price_bars("2025-01-01", 400, 0.001)), last=1.0, asOf="2026-02-04")}, ["SOXL"])
        out = L.lambda_handler({})
        self.assertTrue(out["ok"])
        self.assertEqual(out["margin_months"], 30)
        self.assertIn(L.OUT, store)
        hist = json.loads(store[L.OUT_HISTORY])
        self.assertEqual(len(hist["rows"]), 1)
        self.assertIn(L.BANK, store)


if __name__ == "__main__":
    unittest.main(verbosity=1)
