"""What a row says by what it is, the subjects his lists are put together in, the lines behind the chart, and the ideas in his names."""
import json
import re
import unittest
from pathlib import Path

import numpy as np

import grid as G
import meaning as W
import model as M
import record as R
import shards
import topics

HERE = Path(__file__).resolve().parents[1]
ROOT = HERE.parents[1]
rng = np.random.default_rng(11)


class Purposes(unittest.TestCase):
    def test_every_list_has_a_question_and_two_answers(self):
        P, cat = W.purposes(), json.loads((HERE / "catalog.json").read_text(encoding="utf-8"))
        tags = {v["t"] if isinstance(v, dict) else v[0] for v in (cat.get("lists") or cat).values() if isinstance(v, (dict, list))} if isinstance(cat, dict) else set()
        self.assertGreaterEqual(len(P), 490)
        for t, p in P.items():
            self.assertIn(p["v"], W.VIEWS, t)
            self.assertTrue(p["ask"].endswith("?"), t)
            self.assertEqual(bool(p["hi"]), bool(p["lo"]), t)
        self.assertLessEqual(len(set(P) - tags) if len(tags) > 400 else 0, 5)

    def test_what_a_row_says(self):
        side = lambda s, n, sub="spx": W.side(s, n, sub)
        self.assertEqual(side("FRED:BAMLH0A0HYM2", "ICE BofA US High Yield Index Option-Adjusted Spread"), -1)
        self.assertEqual(side("FRED:WALCL", "Total assets of the Federal Reserve"), 1)
        self.assertEqual(side("AMEX:UDN", "Invesco DB US Dollar Index Bearish Fund"), 1)
        self.assertEqual(side("AMEX:UUP", "Invesco DB US Dollar Index Bullish Fund"), -1)
        self.assertEqual(side("CBOE:VIX", "CBOE Volatility Index"), -1)


class Topics(unittest.TestCase):
    def test_the_menu_file_knows_the_same_pages(self):
        nav = (ROOT / "jh-nav-drawer.js").read_text(encoding="utf-8")
        there = re.search(r'var _wp = " ([a-z0-9 _-]+) ";', nav).group(1).split()
        self.assertEqual(sorted(topics.pages()), sorted(there))
        for p in there:
            self.assertTrue((ROOT / (p + ".html")).exists(), p)

    def test_each_topic_is_judged_on_something_real(self):
        known = {*M.SUBJECTS, "fall", "recession"}
        ids = [t[0] for t in topics.TOPICS]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertLessEqual(set(topics.PAGES), set(ids))
        for t in topics.TOPICS:
            self.assertIn(t[5], known)
            self.assertIn(t[6], (1, -1))

    def test_a_reading_never_sees_the_future(self):
        X = {k: np.cumsum(rng.normal(size=700)).astype(np.float32) for k in "abc"}
        c, r = topics.reading(X, list("abc"), 1)
        cut = {k: v[:500] for k, v in X.items()}
        c2, r2 = topics.reading(cut, list("abc"), 1)
        np.testing.assert_allclose(r[:500], r2, equal_nan=True)
        self.assertGreater(np.isfinite(r).sum(), 400)

    def test_the_verdict_asks_for_both_periods(self):
        band = lambda *v: [[.2, 500], [[x, 100] for x in v]]
        q = {"a": [0, 2.5, 0, 0], "b": [0, 2.1, 0, 0]}
        self.assertEqual(topics.verdict([band(.1, .1, .2, .3, .4), band(.05, .1, .2, .2, .3)], q), "held")
        self.assertEqual(topics.verdict([band(.1, .1, .2, .3, .4), band(.3, .1, .2, .2, .1)], q), "no")
        self.assertEqual(topics.verdict([band(.1, .1, .2, .3, .17), band(.1, .1, .2, .2, .17)], q), "leans")
        self.assertEqual(topics.verdict([band(None, .1, .2, .3, .17), band(.1, .1, .2, .2, .17)], q), "short")

    def test_noise_does_not_hold(self):
        held = 0
        g = G.Grid(today="2026-12-24")
        for _ in range(20):
            r = M.rank(np.cumsum(rng.normal(size=g.n)).astype(np.float32))
            y = np.concatenate([rng.normal(size=g.n - 13), np.full(13, np.nan)])
            y = np.convolve(np.nan_to_num(y), np.ones(13), "same")
            o = topics.odds(g, r, y, G.dn(R.SPLIT))
            a, b = g.days < G.dn(R.SPLIT), g.days >= G.dn(R.SPLIT)
            t = [R.hac(r[k & np.isfinite(r)], y[k & np.isfinite(r)], 13)[1] for k in (a, b)]
            held += topics.verdict(o, {"a": [0, t[0]], "b": [0, t[1]]}) == "held"
        self.assertLessEqual(held, 2)


class Shards(unittest.TestCase):
    def test_the_page_finds_the_same_file(self):
        js = (ROOT / "jh-chart-own.js").read_text(encoding="utf-8")
        self.assertIn("Math.imul(h, 31)", js)
        self.assertEqual([shards.slot(x) for x in ("AMEX:EWT", "FTSE:FNMR", "TVC:US10Y-TVC:US02Y")], [199, 7, 54])      # tests/chart-own.test.js holds the same three


if __name__ == "__main__":
    unittest.main()
