"""His lists inside the engines' own scores: nothing later is known, only what helped goes in, and an engine never stops for it."""
import io
import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

import grid as G
import plug
import topics

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/shared"))
import watch_plug as W  # noqa: E402

NOW = datetime(2026, 12, 27, 3, tzinfo=timezone.utc)
rng = np.random.default_rng(4)


def target(**k):
    own = [float(x) for x in range(101)]
    return dict({"on": True, "lean": 1.0, "share": 1 / 3, "own": own, "mix": [x / 50 - 1 for x in own], "lists": [["1", "SWAN", "Black swan", "High", 20.0]], "what": "x",
                 "odds": {"own": [i / 40 for i in range(21)], "mix": [i / 20 for i in range(21)], "usual": .18, "hit": "a fall"}}, **k)


def doc(**k):
    return {"generated_at": NOW.isoformat(), "day": "2026-12-27", "targets": {"a": target(**k)}}


class S3:
    def __init__(self, body):
        self.body = body

    def get_object(self, Bucket, Key):
        if self.body is None:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.body)}


class Reader(unittest.TestCase):
    def test_the_engines_reading_moves_a_third_of_the_way_the_lists_lean(self):
        t = W.turn(doc(), "a", 50)
        self.assertEqual((t["own"], t["own_place"]), (50, 50.0))
        self.assertAlmostEqual(t["score"], 66.7, places=1)
        self.assertAlmostEqual(W.turn(doc(lean=-1.0), "a", 50)["score"], 33.3, places=1)
        self.assertEqual(W.turn(doc(lean=0.0), "a", 50)["score"], 50)
        self.assertGreater(t["odds"], t["own_odds"])

    def test_it_stays_on_the_engines_own_scale(self):
        for v in (-5, 0, 13.7, 99, 250):
            for lean in (-1.0, 0.3, 1.0):
                self.assertTrue(0 <= W.turn(doc(lean=lean), "a", v)["score"] <= 100)

    def test_a_scale_with_many_equal_steps(self):
        g = [0.0] * 40 + [float(i) for i in range(1, 62)]
        self.assertAlmostEqual(W.place(g, 0), 19.5)
        self.assertEqual(W.place(g, -1), 0)
        self.assertEqual(W.place(g, 99), 100)

    def test_the_engine_keeps_its_own_score_when_there_is_nothing_to_add(self):
        for d, i, v in ((None, "a", 5), (doc(), "b", 5), (doc(on=False), "a", 5), (doc(lean=None), "a", 5), (doc(), "a", None), (doc(own=[]), "a", 5), (doc(), "a", float("nan"))):
            self.assertIsNone(W.turn(d, i, v))

    def test_an_old_or_broken_document_is_no_document(self):
        ok = json.dumps(doc()).encode()
        self.assertIsNotNone(W.load(S3(ok), now=NOW))
        self.assertIsNone(W.load(S3(ok), now=NOW + timedelta(days=7)))
        for b in (None, b"{", b"[]", b"{}"):
            self.assertIsNone(W.load(S3(b), now=NOW))

    def test_the_score_without_the_lists(self):
        self.assertEqual(W.own_of({"score": 79, "without_lists": {"score": 70}}), 70)
        self.assertEqual(W.own_of({"score": 79}), 79)


class Rules(unittest.TestCase):
    Q = {"since": [55, 60], "one": [55, 58], "two": [55, 61], "late_calm": [55, 59], "calm": [55, 58], "sure": .96}

    def test_in_only_where_it_helped_in_every_period(self):
        self.assertTrue(plug.judge(self.Q)[0])
        for k in ("since", "one", "two", "late_calm", "calm"):
            self.assertFalse(plug.judge(dict(self.Q, **{k: [55, 54]}))[0], k)
        self.assertFalse(plug.judge(dict(self.Q, sure=.8))[0])
        self.assertFalse(plug.judge(dict(self.Q, since=[45, 50]))[0])
        self.assertTrue(plug.judge(dict(self.Q, sure=.92))[0])
        self.assertFalse(plug.judge(dict(self.Q, sure=.92), "gold")[0])
        self.assertFalse(plug.judge(dict(self.Q, one=[41, 45]), "gold")[0])

    def test_out_when_it_stops_helping(self):
        self.assertTrue(plug.still(self.Q))
        self.assertFalse(plug.still(dict(self.Q, since=[55, 55.2])))
        self.assertFalse(plug.still(dict(self.Q, two=[55, 53])))
        self.assertFalse(plug.still(dict(self.Q, live=[60, 55, 200])))
        self.assertTrue(plug.still(dict(self.Q, live=[60, 55, 20])))

    def test_pairs_in_the_right_order(self):
        y = np.array([0] * 30 + [1] * 30, float)
        k = np.ones(60, bool)
        self.assertEqual(plug.right(np.arange(60.), y, k), 100)
        self.assertEqual(plug.right(-np.arange(60.), y, k), 0)
        self.assertEqual(plug.right(np.zeros(60), y, k), 50)
        self.assertTrue(np.isnan(plug.right(np.arange(60.), np.zeros(60), k)))

    def test_the_chance_never_falls_as_the_reading_rises(self):
        p = rng.uniform(0, 100, 900)
        c = plug.chance(p, (rng.uniform(0, 130, 900) < p).astype(float))
        self.assertEqual(len(c), 21)
        self.assertTrue(all(b >= a for a, b in zip(c, c[1:])))

    def test_nothing_later_is_known(self):
        g = type("g", (), {})()
        g.days = np.arange(9000, 9000 + 7 * 1200, 7)
        g.n = len(g.days)
        g.dates = [G.iso(x) for x in g.days]
        X = {str(i): np.cumsum(rng.normal(size=g.n)) for i in range(6)}
        P = np.stack([plug.M.rank(v) for v in X.values()]) / 50 - 1
        y = np.concatenate([rng.normal(size=g.n - 13), np.full(13, np.nan)])
        a, _ = plug.learned(g, X, list(X), y, 13, P)
        P2, y2 = P.copy(), y.copy()
        P2[:, 900:], y2[887:] = 1, 5                                    # what followed week 887 ends at week 900
        b, _ = plug.learned(g, X, list(X), y2, 13, P2)
        np.testing.assert_array_equal(np.nan_to_num(a[:900]), np.nan_to_num(b[:900]))

    def test_every_page_named_shows_the_panel(self):
        F, P = topics.folded(), set(topics.pages())
        for e in plug.ENGINES:
            self.assertIn(F.get(e[1], e[1]).replace("/", "-"), P, e[0])
            self.assertIn(e[8], ("in", "beside"))
            self.assertIn(e[7].lstrip("-"), plug.HIT, e[0])
        self.assertEqual(len({e[0] for e in plug.ENGINES}), len(plug.ENGINES))

    def test_the_engines_ask_for_targets_that_are_tested(self):
        ids = {e[0]: e[8] for e in plug.ENGINES}
        for f, i in (("crisis-scorecard", "crisis-score"), ("canary-warroom", "canaries"), ("decision-desk", "decisions"), ("regime-verdict", "regime-verdict")):
            s = (ROOT / ("aws/lambdas/justhodl-%s/source/lambda_function.py" % f)).read_text()
            self.assertIn('"%s"' % i, s)
            self.assertEqual(ids.pop(i), "in")
        self.assertNotIn("in", ids.values())


if __name__ == "__main__":
    unittest.main()
