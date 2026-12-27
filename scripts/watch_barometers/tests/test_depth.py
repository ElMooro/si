"""Every list has a deeper read, every read has its words, and a price that falls is a rate that rises."""
import re
import unittest
from pathlib import Path

import numpy as np

import causes as K
import depth
import docs
import meaning as W

HERE = Path(__file__).resolve().parent.parent


class FakeGrid:
    n = 200


class Depth(unittest.TestCase):
    def setUp(self):
        self.M, self.L, self.J = depth.moves(), depth.lists(), depth.links()

    def test_every_list_is_read(self):
        self.assertEqual(set(self.L), set(W.purposes()))
        self.assertEqual(len(depth.table("depth.tsv")), len(self.L))
        for t, (move, sign, adds) in self.L.items():
            self.assertIn(move, self.M, t)
            self.assertIn(sign, (1, -1), t)
            self.assertRegex(adds, r"[.?]$", t)

    def test_every_story_has_its_words(self):
        want = {(k, s, q) for k, m in self.M.items() for s in (1, -1) for q in m[s][1]}
        self.assertEqual(want, set(self.J))
        self.assertLessEqual({q for _, _, q in want}, set(K.STORIES))
        for k, s in K.STORIES.items():
            for m in s[2].split():
                self.assertTrue(m in K.MARKS or m in K.NOT, (k, m))
        for of, *_ in K.NOT.values():
            self.assertIn(of, K.MARKS)

    def test_words_are_plain(self):
        text = " ".join(" ".join(r) for n in ("moves.tsv", "depth.tsv", "links.tsv") for r in depth.table(n)) + " ".join(" ".join(map(str, s)) for s in K.STORIES.values())
        self.assertNotRegex(text, "[—–]")
        for v in self.J.values():
            self.assertFalse(v.endswith(".") or "because" in v, v)            # the sentence already says it once

    def test_crisis_leads_a_fall_in_eurodollar_rates(self):
        self.assertEqual(self.M["edrates"][-1][1][0], "crisis")                    # his reading is asked first
        for t in "EDFT EDIR SSWP EDIB".split():
            self.assertEqual(self.L[t][:2], ("edrates", 1))

    def test_a_price_that_falls_is_a_rate_that_rises(self):
        r = W.rate
        self.assertEqual([r("ICEEUR:SF32!", False, 96), r("CME:SR32!", True, 4.2), r("HKEX:HB32!", False, 97), r("NASDAQ:SHY", False, 82), r("TVC:US02Y", True, 4)], [-1, 1, -1, -1, 1])
        self.assertEqual([r("TVC:JP02Y-TVC:US02Y", True, 2), r("1-TVC:HK02Y", True, 2), r("ICEEUR:USW1!-TVC:US02Y", False, 98), r("TVC:US03MY-FRED:FEDFUNDS", True, .1)], [-1, -1, -1, 0])
        self.assertEqual([r("FRED:SOFRVOL", True, 3000), r("FRED:SOFRINDEX", True, 1.2), r("FRED:RRPONTSYD", True, 100), r("FRED:SOFR", True, 4)], [0, 0, 0, 1])

    def test_the_read_follows_the_marks(self):
        class C:
            def now(self, k):
                return {"squeeze": (7, 8), "crisis": (2, 9), "cooling": (3, 5)}.get(k, (1, 6))
        d = {"t": "EDFT", "s": "us2y", "ans": [1, 0, "Futures see higher rates"], "now": {"g": 77}}
        a = depth.read(d, C(), self.M, self.L, self.J)
        self.assertEqual((a["side"], a["lead"], a["his"]), (1, "squeeze", "squeeze"))
        self.assertTrue(a["say"].startswith("Futures see higher rates. Most likely because "))
        d["ans"] = [-1, 0, "Futures see lower rates"]
        b = depth.read(d, C(), self.M, self.L, self.J)
        self.assertEqual((b["side"], b["his"], b["lead"]), (-1, "crisis", "cooling"))      # his reading is shown first, the data decide which one leads
        d["ans"] = [-1, 0, "Rising, but more slowly than usual"]
        self.assertEqual(depth.read(d, C(), self.M, self.L, self.J)["side"], 1)

    def test_times(self):
        self.assertEqual(K.times(np.array([1, 2, 3, 30, 31, 60])), 3)
        self.assertEqual(K.times(np.array([])), 0)

    def test_no_private_word(self):
        for f in ("moves.tsv", "links.tsv", "depth.tsv", "causes.py"):
            self.assertIsNone(re.search(r"note(s)? (say|text)|brain", (HERE / f).read_text(encoding="utf-8"), re.I), f)


if __name__ == "__main__":
    unittest.main()
