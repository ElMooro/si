import gzip
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lessons as L  # noqa: E402
import loop as O  # noqa: E402
import tasks as T  # noqa: E402


class Loop(unittest.TestCase):
    def test_only_a_clear_win_counts(self):
        old = {str(i): i < 240 for i in range(440)}
        self.assertFalse(O.verdict(old, old)["better"])
        self.assertFalse(O.verdict(old, {**old, **{str(i): True for i in range(240, 246)}})["better"])          # 6 won, 0 lost: p is .016
        self.assertTrue(O.verdict(old, {**old, **{str(i): True for i in range(240, 262)}})["better"])
        self.assertFalse(O.verdict(old, {i: not v for i, v in old.items()})["better"])                          # more lost than won
        self.assertFalse(O.verdict({"1": False}, {"1": True})["better"])                                        # too few to say

    def test_the_comparison_uses_trial_problems_only_and_new_ones_each_round(self):
        D = {"trial": {k: [{"id": "%s/%d" % (k, i), "shelf": "trial"} for i in range(60)] for k in T.KINDS}}
        a, b = O.gate_set(D, 1, 440), O.gate_set(D, 2, 440)
        self.assertEqual(len(a), 440)
        self.assertLess(len({t["id"] for t in a} & {t["id"] for t in b}), 220)
        D["trial"]["go"][0]["shelf"] = "exam"
        with self.assertRaises(AssertionError):
            O.gate_set(D, 1, 1300)

    def test_waits_for_enough_new_lessons(self):
        self.assertFalse(O.due({"round": 0, "used": 0}, 1499))
        self.assertTrue(O.due({"round": 0, "used": 0}, 1500))
        self.assertFalse(O.due({"round": 1, "used": 1500}, 2200))
        self.assertTrue(O.due({"round": 1, "used": 1500}, 2300))

    def test_what_kaggle_gets(self):
        book = L.take(L.fresh(), [{"id": "mb/go/7", "kind": "go", "shelf": "practice", "ask": "q", "answer": "a", "ok": True, "said": "", "again": False}], "2026-12-28")
        with tempfile.TemporaryDirectory() as f:
            d, k, name = O.pack(f, "someone", 3, O.lesson_file(book, {"mb/go/7"}, "S"))
            rows = [json.loads(x) for x in gzip.open(d + "/lessons.jsonl.gz", "rt")]
            self.assertEqual(rows, [{"system": "S"}, {"id": "mb/go/7", "ask": "q", "answer": "a", "weight": 2}])
            m = json.load(open(k + "/kernel-metadata.json"))
            self.assertTrue(m["is_private"] and m["enable_gpu"])
            self.assertEqual((m["id"], name), ("someone/code-round-3", "someone/code-round-3"))
            compile(open(k + "/run.py").read(), "run.py", "exec")


class Page(unittest.TestCase):
    def test_the_page_gets_counts_and_never_a_lesson_or_a_key(self):
        S = dict(O.fresh(), current={"name": "round 1", "since": "2026", "key": "secret/place", "sha256": "x"}, round=1, used=2, rounds=[{"round": 1, "at": "2026", "training": {"x": 1}, "better": True}])
        d = O.shown(S, {"rows": {"a": {"by": "self", "ask": "question words", "answer": "code"}}, "miss": {}}, 3, 1.234, 10.0, True)
        self.assertEqual((d["lessons"], d["by"], d["spent"], d["need"], d["current"]), (1, {"self": 1}, 1.23, 801, {"name": "round 1", "since": "2026"}))
        self.assertFalse(any(w in str(d) for w in ("question words", "secret/place", "training")))


if __name__ == "__main__":
    unittest.main()
