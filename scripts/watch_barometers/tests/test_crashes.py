"""2008 and Covid: a warning is counted only from what was known then, and the falls that are not those two always stand beside them."""
import unittest

import numpy as np

import crashes as C
import grid as G


class T:
    def __init__(t, g, X, rt=None):
        t.g, t.names = g, sorted(X)
        t.X = np.stack([X[k] for k in t.names]).astype(np.float32)
        t.rt = {k: (rt or {}).get(k, False) for k in t.names}
        t.sp = {k: 7 for k in t.names}
        t.ix, t.key = {k: i for i, k in enumerate(t.names)}, {}


def world(seed=1):
    g = G.Grid(today="2026-12-20")
    r = np.random.default_rng(seed)
    at = lambda d: int(np.searchsorted(g.days, G.dn(d), side="right")) - 1
    walk = lambda s: np.cumsum(r.normal(0, s, g.n))
    a, b, c, d = at("2007-10-09"), at("2009-03-09"), at("2020-02-19"), at("2020-03-23")
    spx = np.linspace(4, 9, g.n) + walk(.004)
    for x, y, f in ((a, b, .8), (c, d, .4)):
        k = np.zeros(g.n)
        k[x:y + 1] = np.linspace(0, -f, y - x + 1)
        k[y:] = -f
        spx = spx + k
    early = 5 + walk(.004)                                       # leaves its best 40 weeks before each top and goes on falling
    for x, y in ((a, b), (c, d)):
        k = np.zeros(g.n)
        k[x - 40:y + 1] = np.linspace(0, -.9, y - x + 41)
        k[y:] = np.linspace(-.9, 0, 60).tolist() + [0] * (g.n - y - 60)
        early = early + k
    young = np.full(g.n, np.nan)
    young[at("2022-06-01"):] = np.exp(3 + walk(.01)[at("2022-06-01"):])
    return g, T(g, {"SPX": np.exp(spx), "EARLY": np.exp(early), "YOUNG": young}), spx


class Crashes(unittest.TestCase):
    def setUp(self):
        self.g, self.t, spx = world()
        self.c = C.Crashes(self.t, {"spx": spx})

    def test_parts(self):
        c, ix = self.c, self.t.ix
        self.assertEqual(c.part(ix["EARLY"]), "E")
        self.assertGreater(c.lead["2008"][ix["EARLY"]], 13)
        self.assertEqual(c.part(ix["SPX"]), "C")
        self.assertEqual(c.side[ix["SPX"]], -1)
        self.assertEqual(c.part(ix["YOUNG"]), "Y")

    def test_turned_uses_nothing_from_later(self):
        a = self.c.at["Covid"][0]
        cut = T(self.g, {k: np.where(np.arange(self.g.n) <= a + 60, self.t.X[i], np.nan) for k, i in self.t.ix.items()})
        d = C.Crashes(cut, {"spx": self.c.spx})
        i = self.t.ix["EARLY"]
        self.assertTrue((d.on[i, :a + 60] == self.c.on[i, :a + 60]).all())

    def test_a_quiet_row_votes_only_after_the_crash_it_learned_from(self):
        c, i = self.c, self.t.ix["EARLY"]
        S = c.vote(i, np.zeros(self.g.n, np.float32), 1)
        a, b = c.after
        self.assertTrue((S[:a] == 0).all())
        self.assertTrue((S[b:] == 1).all())                       # it fell with stocks: its rise speaks for them
        self.assertTrue((c.vote(i, np.full(self.g.n, .3, np.float32), 1) == np.float32(.3)).all())

    def test_the_document_keeps_the_other_falls(self):
        fell = np.zeros(self.g.n)
        d = C.doc(self.c, [0, 1, 2], {}, fell)
        self.assertIn("2018", d["at"])
        self.assertEqual(d["how"], "far")
        self.assertEqual(sum(d["parts"].values()), 3)
        r = self.c.row(self.t.ix["EARLY"])
        self.assertEqual(len(r), 12)
        self.assertTrue(all(len(x) == 13 for x in r[9:]))

    def test_a_spread_gets_its_full_name(self):
        import daily
        out, m = {"1": {"rows": [{"s": "A-B", "n": ""}, {"s": "C", "n": "Own"}]}}, {"crash": {"rows": [["A-B", "", 1, [], 1]]}}
        daily.full_names(out, m, {"rows": [["A-B", "Alpha - Beta", 2], ["C", "Other", 0]]})
        self.assertEqual([r["n"] for r in out["1"]["rows"]], ["Alpha - Beta", "Own"])
        self.assertEqual(m["crash"]["rows"][0][1], "Alpha - Beta")


if __name__ == "__main__":
    unittest.main()
