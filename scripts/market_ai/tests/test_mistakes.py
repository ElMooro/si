"""Learning from misses: it must never see the year it corrects, must find a planted fault, and must not take over without live proof."""
import unittest

import numpy as np

import brain as B
import cross as C
import grades as G
import mistakes as E
import stocks as K
import versions as V


def panel(fault=0.0, seed=4, names=120):
    r = np.random.default_rng(seed)
    ms = K.months("2000-01", "2019-12")
    n = len(ms)
    ok = np.ones((names, n), bool)
    f = {k: K.rank(r.normal(size=(names, n)), ok) for k in ("a", "b", "c")}
    y = .1 * f["a"] + fault * f["b"] + r.normal(size=(names, n)) * .3
    y[:, -1] = np.nan
    return {"names": ["N%d" % i for i in range(names)], "title": ["Name %d" % i for i in range(names)], "months": ms, "ok": ok, "feats": f, "fwd1": y, "fwd3": y, "last": n - 1, "late": None}


class Misses(unittest.TestCase):
    def test_finds_a_planted_fault(self):
        P = panel(fault=-.15)
        sc = P["feats"]["a"].astype(float)
        new = E.corrected(P, sc, "fwd1", 1, C.fit_line(0.05), first=2005)
        h = E.helped(P, new, sc, "fwd1", P["ok"], "2008")
        self.assertGreater(h["gain"], .05)
        self.assertLess(h["luck"], .01)
        self.assertLess(E.weights(P, sc, "fwd1", 1, P["last"])["b"], 0)
        c = E.common(P, sc, "fwd1", P["ok"])
        self.assertEqual(c["traits"][0][0], "b")
        self.assertGreater(c["traits"][0][1], 0)

    def test_noise_gives_nothing_to_act_on(self):
        P = panel()
        sc = P["feats"]["a"].astype(float)
        h = E.helped(P, E.corrected(P, sc, "fwd1", 1, C.fit_line(0.05), first=2005), sc, "fwd1", P["ok"], "2008")
        self.assertTrue(h["gain"] < .01 or h["luck"] > .05, h)

    def test_a_year_never_corrects_itself(self):
        P = panel(fault=-.15)
        sc = P["feats"]["a"].astype(float)
        a = E.corrected(P, sc, "fwd1", 1, C.fit_line(0.05), first=2005)
        j = P["months"].index("2012-01")
        P["fwd1"][:, j - 1:] = 7 * P["feats"]["c"][:, j - 1:]
        b = E.corrected(P, sc, "fwd1", 1, C.fit_line(0.05), first=2005)
        np.testing.assert_allclose(a[:, :j + 12], b[:, :j + 12])
        self.assertFalse(np.allclose(a[:, j + 12:], b[:, j + 12:], equal_nan=True))

    def test_places_only(self):
        P = panel()
        w = E.newest(P, P["feats"]["a"].astype(float), "fwd1", P["ok"], 1)
        self.assertEqual(w["month"], P["months"][-2])
        for r in w["misses"] + w["hits"]:
            self.assertTrue(80 <= r[2] <= 100 and 0 <= r[3] <= 100)

    def test_taking_over_needs_live_days(self):
        t = {"x": {"gain": .02, "luck": .001}}
        self.assertIsNone(V.challenge_names(t, {"x": (.1, 39), "own": (.05, 39)}, "own"))
        self.assertIsNone(V.challenge_names(t, {"x": (.04, 60), "own": (.05, 60)}, "own"))
        self.assertIsNone(V.challenge_names({"x": {"gain": .02, "luck": .2}}, {"x": (.1, 60), "own": (.05, 60)}, "own"))
        self.assertEqual(V.challenge_names(t, {"x": (.1, 60), "own": (.05, 60)}, "own"), "x")

    def test_the_late_lesson_is_the_newest_one(self):
        P = panel()
        n = len(P["months"])
        for k in P["feats"]:
            P["feats"][k] = np.column_stack([P["feats"][k], P["feats"][k][:, -1], P["feats"][k][:, -1]])
        P["ok"] = np.ones((120, n + 2), bool)
        P["fwd1"] = np.column_stack([P["fwd1"], np.full((120, 2), np.nan)])
        P["late"] = np.random.default_rng(1).normal(size=120)
        fit = C.fit_line()
        _, _, a = C.teach(P, "fwd1", fit, 1, P["last"])
        _, _, b = C.teach(P, "fwd1", fit, 1, P["last"], late=True)
        self.assertEqual(b - a, 120)


class Notes(unittest.TestCase):
    def test_a_note_is_read_once(self):
        ns = [(5, "When the VIX goes above 40, stocks rally."), (9, "I like insiders buying")]
        k, n = B.read_notes({}, ns)
        self.assertEqual((n, len(k["rules"])), (2, 1))
        k2, n2 = B.read_notes(k, ns + [(12, "When the VIX goes above 40, stocks rally.")])
        self.assertEqual((n2, list(k2["rules"].values())[0]["n"]), (1, 2))

    def test_a_video_is_counted_as_it_stands_and_says_nothing_about_his_taste(self):
        mine, film = [(5, "I like insiders buying")], [(900, "I like insiders buying. When the VIX goes above 40, stocks rally.", "abc"), (901, "four more words here", "abc")]
        k, n = B.read_notes({}, mine + film)
        self.assertEqual((n, k["read"], k["until"], len(k["rules"]), k["videos"]["abc"]["words"]), (1, 1, 5, 0, 16))
        k2, n2 = B.read_notes(k, mine + [(950, *film[0][1:]), film[1], (20, "I like low debt")])       # checked again later, and a note that came in late
        self.assertEqual((n2, k2["videos"]["abc"]["words"], k2["videos"]["abc"]["first"]), (1, 16, 900))
        self.assertEqual(B.read_notes(k2, mine, False)[0]["videos"].keys(), {"abc"})                     # the store was silent
        self.assertEqual(B.read_notes(k2, mine)[0]["videos"], {})                                       # he took it out

    def test_what_is_kept_holds_no_note(self):
        k, _ = B.read_notes({}, [(5, "Zebra marmalade: when the VIX goes above 40, stocks rally. My secret plan is orchids.")])
        t = str(k).lower()
        for w in ("zebra", "marmalade", "secret", "orchid", "rally"):
            self.assertNotIn(w, t)


if __name__ == "__main__":
    unittest.main()
