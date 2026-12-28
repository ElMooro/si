import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import lessons as L  # noqa: E402


class Lessons(unittest.TestCase):
    row = {"id": "mb/go/7", "kind": "go", "shelf": "practice", "ask": "q", "answer": " a ", "ok": True, "said": "", "again": False}

    def test_only_what_passed_becomes_a_lesson(self):
        b = L.take(L.fresh(), [self.row, {**self.row, "id": "mb/go/8", "ok": False, "said": "case 1"}], "2026-12-28")
        self.assertEqual(list(b["rows"]), ["mb/go/7"])
        self.assertEqual(b["miss"]["mb/go/8"]["n"], 1)
        b = L.take(b, [{**self.row, "id": "mb/go/8", "again": True}], "2026-12-29")
        self.assertEqual((len(b["rows"]), b["miss"]), (2, {}))

    def test_no_exam_or_trial_problem_can_be_learned(self):
        for s in ("exam", "trial"):
            with self.assertRaises(SystemExit):
                L.take(L.fresh(), [{**self.row, "shelf": s}], "2026-12-28")

    def test_a_second_try_shows_what_failed(self):
        t = {"id": "x", "lang": "go", "kind": "go", "ask": "Q"}
        q = L.ask_turns(t, {"n": 1, "answer": "A", "said": "case 1: it gave 2"})
        self.assertEqual([r for r, _ in q], ["system", "user", "assistant", "user"])
        self.assertIn("it gave 2", q[-1][1])


class Own(unittest.TestCase):
    def test_its_own_right_answers_become_lessons_but_never_exam_or_cut_ones(self):
        import tasks as T
        D = {"practice": {k: [] for k in T.KINDS}}
        D["practice"]["go"] = [{"id": "mb/go/1"}, {"id": "mb/go/2"}]
        D["practice"]["go"] = [dict(t, kind="go") for t in D["practice"]["go"]]
        s = lambda i, a="x": {"id": i, "kind": "go", "ask": "q", "answer": a}   # noqa: E731
        book = L.fresh()
        self.assertEqual(L.own(book, {"solved": [s("mb/go/1"), s("mb/go/2", "y" * 4000), s("he/go/1"), s("mb/go/1~3"), s("mb/go/9")]}, D), 2)
        self.assertEqual(sorted(book["rows"]), ["mb/go/1", "mb/go/1~3"])


if __name__ == "__main__":
    unittest.main()
