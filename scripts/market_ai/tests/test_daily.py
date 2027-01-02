"""Versions, grades and written-down models must behave exactly as the page says they do."""
import unittest

import numpy as np

import assets as A
import features as F
import grades as G
import learn as L
import models as M
import series as Q
import store as S
import versions as V


def world(seed=3, n=1500):
    r = np.random.default_rng(seed)
    days = F.with_newest(F.grid("2023-06-30", "1994-01-07"))
    X = r.normal(size=(len(days), 30)).astype(np.float32)
    y = (0.9 * X[:, 4] + r.normal(size=len(days)))
    y[days + 28 > days[-1]] = np.nan
    e = np.where(np.isfinite(y), (y > 0).astype(float), np.nan)
    return X, y, e, days, ["r%d|level" % i for i in range(30)]


class Written(unittest.TestCase):
    def test_a_written_model_says_the_same(self):
        X, y, e, days, nm = world()
        ok = np.isfinite(y)
        ix = {n: i for i, n in enumerate(nm)}
        for fit in (L.ridge(3.0), L.trees(rounds=40), L.blend(L.ridge(10.0), L.trees(rounds=40))):
            f = fit(X[ok], y[ok], 0)
            d = M.pack(f, nm)
            np.testing.assert_allclose(M.run(d, X[-50:], ix), f(X[-50:]), atol=1e-3)
            w = M.why(d, X[-1], ix)
            self.assertEqual(max(w, key=lambda k: abs(w[k])) if abs(X[-1, 4]) > 1 else "r4|level", "r4|level")

    def test_columns_may_move_or_go(self):
        X, y, e, days, nm = world()
        ok = np.isfinite(y)
        d = M.pack(L.ridge(3.0)(X[ok], y[ok]), nm)
        a = M.run(d, X[-5:], {n: i for i, n in enumerate(nm)})
        b = M.run(d, X[-5:, ::-1], {n: 29 - i for i, n in enumerate(nm)})
        np.testing.assert_allclose(a, b, atol=1e-6)
        self.assertTrue(np.isfinite(M.run(d, X[-5:, 1:], {n: i for i, n in enumerate(nm[1:])})).all())


class Exam(unittest.TestCase):
    def test_the_exam_copy_has_not_seen_the_exam(self):
        X, y, e, days, nm = world()
        t = {"train": y, "y": e}
        raw = L.walk(X, y, days, 28, L.ridge(3.0))
        last = int(days[-1])
        a = V.teach(X, nm, t, days, 28, L.ridge(3.0), raw, last, 4)
        late = days >= last - V.EXAM - 28
        b = V.teach(X, nm, {"train": np.where(late, 50.0, y), "y": np.where(late, 1.0, e)}, days, 28, L.ridge(3.0), raw, last, 4)
        self.assertEqual(a["exam"]["model"], b["exam"]["model"])
        self.assertEqual(a["exam"]["cal"], b["exam"]["cal"])
        self.assertNotEqual(a["live"]["model"], b["live"]["model"])

    def test_a_worse_version_scores_worse(self):
        X, y, e, days, nm = world()
        ix, last = {n: i for i, n in enumerate(nm)}, int(days[-1])
        raw = L.walk(X, y, days, 28, L.ridge(3.0))
        good = V.teach(X, nm, {"train": y, "y": e}, days, 28, L.ridge(3.0), raw, last, 4)
        bad = V.teach(X, nm, {"train": -y, "y": e}, days, 28, L.ridge(3.0), raw, last, 4)
        self.assertLess(V.exam(good, X, ix, e, days, 28, last)[0], V.exam(bad, X, ix, e, days, 28, last)[0])

    def test_a_recipe_change_needs_live_proof(self):
        X, y, e, days, nm = world()
        rec = []
        for m, f in (("good", 1.0), ("poor", 0.0)):
            raw = np.where(L.years(days) >= 2000, f * X[:, 4] + (1 - f) * X[:, 9], np.nan)
            p, b = L.odds(raw, e, days, 28, 4)
            rec.append({"method": m, "inputs": "x", "p": p, "base": b})
        self.assertIsNone(V.challenge(rec, ["poor", "x"], e, days, {}))
        self.assertIsNone(V.challenge(rec, ["poor", "x"], e, days, {"good | x": (0.2, 39), "poor | x": (0.25, 60)}))
        self.assertIsNone(V.challenge(rec, ["poor", "x"], e, days, {"good | x": (0.26, 60), "poor | x": (0.25, 60)}))
        self.assertEqual(V.challenge(rec, ["poor", "x"], e, days, {"good | x": (0.2, 60), "poor | x": (0.25, 60)}), ["good", "x"])

    def test_standing_counts_the_tries(self):
        self.assertEqual(V.standing({"skill": .1, "luck": .0005}, 100), "firm")
        self.assertEqual(V.standing({"skill": .1, "luck": .02}, 100), "weak")
        self.assertEqual(V.standing({"skill": -.1, "luck": .001}, 100), "none")


class Graded(unittest.TestCase):
    def px(self):
        r = np.random.default_rng(5)
        d = [x for x in range(Q.dn("2015-01-01"), Q.dn("2020-12-31")) if (x + 3) % 7 < 5]
        return {"M%d" % k: list(zip([Q.ds(x) for x in d], 100 * np.exp(np.cumsum(r.normal(0, .01, len(d)))))) for k in range(14)}

    def test_markets_are_graded_once_and_only_when_known(self):
        px = self.px()
        c = {"as_of": "2020-11-20", "assets": [{"id": k, "score": i, "momentum": 1.0 * i, "bands": {"28": [-1, 5]}} for i, k in enumerate(px)]}
        done = {}
        self.assertEqual(G.markets({"px": px, "as_of": "2020-12-10"}, [c], done), 0)
        self.assertEqual(G.markets({"px": px, "as_of": "2020-12-30"}, [c], done), 1)
        first = list(done.values())[0]
        self.assertEqual(first[-2:], [14, 14])
        self.assertEqual(G.markets({"px": {k: [(d, 2 * p) for d, p in v] for k, v in px.items()}, "as_of": "2020-12-30"}, [c], done), 0)
        self.assertIs(list(done.values())[0], first)

    def test_summary(self):
        s, live = G.summary({"a|1": ["1", .8, .5, .6, 1, {"m | x": .9}], "a|2": ["2", .2, .5, .6, 0, {"m | x": .1}], "assets28|1": ["1", .1, .1, .1, .1, 5, 9]})
        self.assertAlmostEqual(s["a"]["miss"], .04)
        self.assertEqual(live["a"]["m | x"][1], 2)
        self.assertNotIn("assets28", s)

    def test_bands_hold_about_eight_of_ten(self):
        r = np.random.default_rng(9)
        d = [x for x in range(Q.dn("1993-01-01"), Q.dn("2020-12-31")) if (x + 3) % 7 < 5]
        vol = .006 + .012 * (np.sin(np.arange(len(d)) / 90) + 1) / 2
        px = list(zip([Q.ds(x) for x in d], 100 * np.exp(np.cumsum(r.normal(0, 1, len(d)) * vol))))
        days = F.grid("2020-12-25")
        b = A.ranges(px, days, F.fwd(px, days, 28), 28)
        self.assertTrue(.72 < b["held"] < .88)
        self.assertGreater(b["gain"], 0.03)
        self.assertLess(b["lo"], 0 < b["hi"])


class Locks(unittest.TestCase):
    def test_it_can_write_only_its_own_files(self):
        for k, b in (("data/market-ai.json", S.BUCKET), ("data/market-ai/calls/2026-12-23.json", S.BUCKET), ("market-ai/standing.json", S.PRIVATE)):
            self.assertTrue(S.allowed(k, b))
        for k, b in (("data/regime-verdict.json", S.BUCKET), ("market-ai/standing.json", S.BUCKET), ("config/trigger-limits.json", S.BUCKET), ("brain/x.json", S.PRIVATE)):
            self.assertFalse(S.allowed(k, b))

    def test_it_can_only_get_and_put_files(self):
        from pathlib import Path
        text = "".join(p.read_text() for p in Path(S.__file__).parent.glob("*.py"))
        for bad in ('client("lambda"', 'client("events"', 'client("scheduler"', 'client("sagemaker"', "delete_object", "invoke(", "put_function", "create_training_job"):
            self.assertNotIn(bad, text)


if __name__ == "__main__":
    unittest.main()
