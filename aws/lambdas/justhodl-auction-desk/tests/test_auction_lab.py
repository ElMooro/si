"""The Treasury auctions page's engine parts: rows, dates by rule, the comparison and the test, on made cases with known answers."""
import copy
import gzip
import io
import json
import math
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT.parents[1] / "shared"), str(ROOT / "source")]
import al_build as BD  # noqa: E402
import al_rows as A  # noqa: E402
import al_run  # noqa: E402
import al_stats as S  # noqa: E402
import market_events as ME  # noqa: E402


def days(first, n):
    d, out = date.fromisoformat(first), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def note(d, cov, b="10-Year", **k):
    return dict({"d": d, "k": "C", "b": b, "term": b, "cusip": "X" + d, "re": 0, "bn": 40.0, "add": 0.0, "cov": cov, "basis": "p", "y": 4.0, "gap": 0.0, "spr": 5.0}, **k)


class Rows(unittest.TestCase):
    def test_maturity_an_auction_belongs_to(self):
        self.assertEqual(A.bucket({"instrument_kind": "NOMINAL_COUPON", "term": "9-Year 10-Month"}), "10-Year")
        self.assertEqual(A.bucket({"instrument_kind": "NOMINAL_COUPON", "term": "5-Year", "original_term": "7-Year"}), "5-Year")     # a five-year sale topping up an old seven-year
        self.assertEqual(A.bucket({"instrument_kind": "BILL", "term": "13-Week"}), "13-Week")
        self.assertEqual(A.bucket({"instrument_kind": "BILL", "term": "11-Day", "issue_date": "2020-03-01", "maturity_date": "2020-03-12"}), "Other")

    def test_price_method(self):
        for d, b, k, want in (("1992-08-31", "2-Year", "C", False), ("1992-09-22", "2-Year", "C", True), ("1998-08-12", "10-Year", "C", False), ("1998-11-04", "10-Year", "C", True), ("1997-01-29", "10-Year", "T", True), ("1998-10-26", "13-Week", "B", False)):
            self.assertEqual(S.one_price({"d": d, "b": b, "k": k}), want, d + b)


class Score(unittest.TestCase):
    def test_plus_is_always_stronger(self):
        rows = [note((date(2020, 1, 1) + timedelta(days=30 * i)).isoformat(), 2.4 + 0.1 * (i % 3), gap=float(i % 3), spr=4.0 + i % 3, pd=10.0 + i % 3, ind=60.0 + i % 3) for i in range(12)]
        S.score(rows + [note("2021-01-15", 3.5, gap=-9.0, spr=1.0, pd=2.0, ind=90.0)])
        rows.append(note("2021-01-15", 3.5, gap=-9.0, spr=1.0, pd=2.0, ind=90.0))
        q = S.score(rows)[-1]
        self.assertTrue(all(q["z"][k] == 3.0 or q["z"][k] > 2 for k in S.SIGN), q["z"])
        self.assertGreater(q["s"], 2)

    def test_closeness_is_not_compared_across_the_change_of_method(self):
        rows = [note((date(1997, 1, 7) + timedelta(days=60 * i)).isoformat(), 2.4 + 0.1 * (i % 2), spr=1.0 + 0.1 * (i % 2)) for i in range(11)] + [note("1998-11-04", 2.4, spr=6.5)]
        q = S.score(rows)[-1]
        self.assertIn("cov", q["z"])
        self.assertNotIn("spr", q["z"])

    def test_no_figure_no_score(self):
        rows = [note((date(2020, 1, 1) + timedelta(days=30 * i)).isoformat(), 2.4 + 0.1 * (i % 3)) for i in range(5)]
        self.assertTrue(all("s" not in q for q in S.score(rows)))


class Events(unittest.TestCase):
    def test_tops_shocks_and_money(self):
        d = days("2000-01-03", 400)
        px = [(x, 100 + i) for i, x in enumerate(d[:200])] + [(x, 299 * (1 - 0.021 * min(i + 1, 10))) for i, x in enumerate(d[200:300])] + [(x, 240 + i) for i, x in enumerate(d[300:])]
        weeks = [(d[i], -0.5 if i < 200 else 0.4) for i in range(0, 400, 5)]
        T, Sh, K = ME.events(px, weeks, "2000-01-01")
        self.assertEqual([(t["d"], t["fall"], t["group"]) for t in T], [(d[199], -21.0, "top_ample")])
        self.assertEqual([(t["d"], t["group"]) for t in Sh], [(d[204], "shock_tight")])                       # the fifth day of 2% falls is the first 10% down
        doc = ME.document(T + Sh, d[-1])
        self.assertEqual([e["kind"] for e in doc["events"]], ["top", "shock"])
        self.assertEqual(set(doc["rules"]), {"top", "shock", "money", "known"})

    def test_a_top_needs_the_fall(self):
        d = days("2000-01-03", 60)
        self.assertEqual(ME.tops([(x, 100 - (9 if i == 30 else 0)) for i, x in enumerate(d)]), [])


class Honest(unittest.TestCase):
    def test_luck_and_slope(self):
        pool = [math.sin(i) for i in range(1000)]
        self.assertGreater(S.luck([0.1, -0.1, 0.0], pool), 0.5)
        self.assertLess(S.luck([-0.99, -0.98, -0.97, -0.99], pool), 0.02)
        x = [math.sin(i / 3) for i in range(200)]
        self.assertGreater(S.nw(x, [2 * v + 0.1 * math.cos(7 * i) for i, v in enumerate(x)], 6), 8)
        self.assertIsNone(S.nw(x[:10], x[:10], 6))


class Run(unittest.TestCase):
    def test_yahoo_refuses_bars_that_are_no_trading_day(self):
        def answer(stamps):
            return lambda url: {"chart": {"result": [{"meta": {"gmtoffset": -18000}, "timestamp": stamps, "indicators": {"quote": [{"close": [100.0 + i for i in range(len(stamps))]}]}}]}}
        wed, thu, sun = 1798036200, 1798122600, 1798381800                                                 # Dec 23, 24 and 27 2026, 14:30 UTC
        self.assertEqual(al_run.yahoo(0, 1, answer([wed, thu])), {"2026-12-23": 100.0, "2026-12-24": 101.0})
        self.assertEqual(al_run.yahoo(0, 1, answer([wed, thu, thu + 9000])), {"2026-12-23": 100.0, "2026-12-24": 102.0})    # today's live bar sent twice
        for bad in ([wed, wed + 60, thu], [wed, sun]):
            with self.assertRaises(ValueError):
                al_run.yahoo(0, 1, answer(bad))

    def test_closes_that_do_not_match_the_bank_are_not_kept(self):
        d = days("2026-11-23", 24)
        kept = {"b": gzip.compress(json.dumps({"rows": [[x, 7000.0] for x in d[:20]]}).encode())}

        class S3:
            def get_object(self, Bucket, Key):
                return {"Body": io.BytesIO(kept["b"])}

            def put_object(self, **k):
                raise AssertionError("nothing may be written")
        old = al_run.yahoo
        al_run.yahoo = lambda a, b, get=None: {x: 7580.0 for x in d}
        try:
            notes = []
            rows = al_run.spx(S3(), "b", 1798122600, notes)
        finally:
            al_run.yahoo = old
        self.assertEqual((len(rows), rows[-1][1], len(notes)), (20, 7000.0, 1))

    def test_a_day_still_trading_is_no_close(self):
        rows = [["2026-12-23", 7378.1], ["2026-12-24", 7429.25]]
        self.assertEqual(al_run.closed(rows, 1798140600), rows[:1])                 # Dec 24, 19:30 UTC
        self.assertEqual(al_run.closed(rows, 1798140600 + 2 * 3600), rows)          # 21:30 UTC, after the close

    def test_words(self):
        self.assertNotIn("-0.0", json.dumps(BD.word(-0.01)))
        for z, w in ((1.2, "strong"), (0.5, "good"), (0.0, "usual"), (-0.5, "soft"), (-1.3, "weak")):
            self.assertEqual(BD.word(z), w)
        c = [dict(note("2026-12-23", 2.6), title="10-year note", word="good", s=0.5), dict(note("2026-12-23", 2.6, b="2-Year"), title="2-year note", word="weak", s=-1.2)]
        self.assertEqual(BD.day_title("2026-12-23", copy.deepcopy(c)), "Wednesday, Dec 23: 2 sales, $80 billion. The 10-year note sold well, the 2-year note sold poorly.")


if __name__ == "__main__":
    unittest.main()
