import os
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import daily as N  # noqa: E402
import gen  # noqa: E402
import judge as J  # noqa: E402
import memory as K  # noqa: E402
import own  # noqa: E402
import tasks as T  # noqa: E402


def row(i, kind, ok, tries=1, **k):
    return dict({"do": "practice", "id": i, "kind": kind, "ok": ok, "tries": tries, "words": "sum of squares", "ask": "write it", "answer": "```\nx\n```", "secs": 1}, **k)


def night(rows, day="2026-12-28", who="own"):
    return [{"day": day, "shard": 0, "who": who, "model": "m-" + who, "sha256": "f" + who, "minutes": 5, "rows": rows}]


class Shelves(unittest.TestCase):
    def test_a_problem_number_is_on_one_shelf_in_every_language(self):
        self.assertEqual([T.shelf_of(n) for n in (10, 15, 11, 600)], ["trial", "exam", "practice", "trial"])

    def test_own_tasks_have_unique_names_and_three_shelves(self):
        t = list(own.tasks())
        self.assertEqual(len(t), len({x["id"] for x in t}))
        for k in ("sql", "data", "web", "shell", "justhodl"):
            have = {s: sum(x["kind"] == k and x["shelf"] == s for x in t) for s in ("practice", "trial", "exam")}
            self.assertGreaterEqual(have["exam"], T.EXAM_N[k] - 2 * (k == "justhodl"), k)
            self.assertGreaterEqual(have["trial"], 3, k)

    def test_exam_questions_are_not_practice_questions(self):
        t = list(own.tasks())
        self.assertFalse({x["ask"] for x in t if x["shelf"] == "exam"} & {x["ask"] for x in t if x["shelf"] != "exam"})

    def test_families_never_reach_the_exam_and_stay_on_one_shelf(self):
        t, seen = list(gen.tasks()), {}
        self.assertEqual(len(t), len({x["id"] for x in t}))
        for x in t:
            self.assertIn(x["shelf"], ("practice", "trial"))
            self.assertEqual(seen.setdefault(x["id"].rsplit("-", 1)[0], x["shelf"]), x["shelf"])
        for k in ("sql", "data", "web", "shell", "justhodl"):
            self.assertGreaterEqual(sum(x["kind"] == k and x["shelf"] == "practice" for x in t), 60, k)

    def test_rust_from_java_and_python(self):
        py = {"task_id": "MBPP/11", "test": "def check(candidate):\n    assert candidate([1, 2], 'a') == {'a': 1}\n    assert candidate([], '') == {}\n", "description": "Do it.\n>>> x"}
        jv = {"prompt": "class A {\n public static HashMap<String, Integer> doIt(List<Integer> listOne, String s) {\n"}
        t = T.rust_task("practice", py, jv, "practice")
        self.assertIn("fn do_it(list_one: Vec<i64>, s: String) -> HashMap<String, i64>", t["stub"])
        self.assertIn('HashMap::<String, i64>::from([("a".to_string(), 1i64)])', t["test"])


class Reading(unittest.TestCase):
    def test_code_of(self):
        self.assertEqual(J.code_of("Sure:\n```go\nfunc a() {}\n```\nDone"), "func a() {}\n")
        self.assertEqual(J.code_of("```python\nx = 1"), "x = 1\n")

    def test_go_imports_follow_use(self):
        p = J.go_program('package main\nimport "fmt"\nfunc f() int { return int(math.Abs(1)) }\nfunc main() { fmt.Println("strings.x") }', "func main() { f() }")
        self.assertIn('"math"', p)
        self.assertNotIn('"fmt"', p)
        self.assertNotIn('\t"strings"', p)
        self.assertEqual(p.count("func main"), 1)

    def test_last_line(self):
        self.assertEqual(J.last_line("First 2.\nThen\n**Answer:** [1, 2]"), "[1, 2]")
        self.assertEqual(J.last_line("```python\nprint(f(4))\n```\n\n5"), "5")
        self.assertEqual(J.last_line("so it gives\n```\n16\n```\n"), "16")
        self.assertTrue(J.same_text("(1, 2)", "(1,2)"))
        self.assertFalse(J.same_text("'a'", "'b'"))


class Judge(unittest.TestCase):
    """These start real programs behind the wall."""
    T = {"kind": "python", "lang": "python", "entry": "f", "stub": "def f(x):\n", "test": "def check(c):\n    assert c(2) == 4\n"}

    def test_right_wrong_and_forever(self):
        self.assertTrue(J.judge(self.T, "```python\ndef f(x):\n    return x*x\n```")["ok"])
        self.assertIn("AssertionError", J.judge(self.T, "```python\ndef f(x):\n    return x\n```")["said"])
        self.assertIn("longer than", J.judge(dict(self.T, seconds=2), "```python\ndef f(x):\n    while 1: pass\n```")["said"])

    def test_no_network_no_keys_no_reach(self):
        code = "```python\ndef f(x):\n    import os, socket\n    assert not [k for k in os.environ if 'AWS' in k or 'TOKEN' in k or 'GITHUB' in k], 'keys'\n    assert os.getuid() == 65534, 'user'\n    try:\n        socket.create_connection(('1.1.1.1', 53), 2)\n    except OSError:\n        return 4\n    return 0\n```"
        os.environ["AWS_SECRET_ACCESS_KEY"] = "x"
        try:
            self.assertEqual(J.judge(self.T, code), {"ok": True, "said": ""})
        finally:
            del os.environ["AWS_SECRET_ACCESS_KEY"]

    def test_own_right_answers_pass(self):
        for t in own.tasks():
            if t["kind"] in ("sql", "shell") and t["shelf"] == "exam" or t["kind"] == "justhodl":
                self.assertTrue(J.judge(t, t["right"])["ok"], t["id"])

    def test_family_right_answers_pass(self):
        for t in gen.tasks():
            if t["kind"] in ("sql", "shell", "justhodl") and t["id"].endswith("-3") or t["kind"] == "data" and t["id"].endswith("0-3"):
                self.assertTrue(J.judge(t, t["right"])["ok"], t["id"])

    def test_tests_judge_wants_tests_that_catch_mistakes(self):
        t = {"kind": "tests", "lang": "python", "judge": "tests", "right": "def g(a, b):\n    return a + b\n", "wrong": [["return a - b", "def g(a, b):\n    return a - b\n"]], "may_miss": 0}
        self.assertTrue(J.judge(t, "```python\nassert g(1, 2) == 3\n```")["ok"])
        self.assertIn("although", J.judge(t, "```python\nassert g(1, 0) == 1\n```")["said"])
        self.assertIn("correct code", J.judge(t, "```python\nassert g(1, 2) == 4\n```")["said"])


class Memory(unittest.TestCase):
    def test_similar_leaves_out_the_same_problem_in_another_language(self):
        S = [{"id": "mb/go/12", "kind": "go", "words": "sort a matrix by row sum", "ask": "", "answer": ""}, {"id": "mb/go/13", "kind": "go", "words": "count words in a matrix", "ask": "", "answer": ""}]
        self.assertEqual([s["id"] for s in K.similar({"id": "mb/go/12", "kind": "go", "words": "sort a matrix"}, S, 2)], ["mb/go/13"])
        self.assertEqual(K.similar({"id": "x", "kind": "php", "words": "sort"}, S, 2), [])

    def test_decide(self):
        self.assertEqual([K.decide(5, 1, 12), K.decide(2, 0, 12), K.decide(1, 5, 12), K.decide(3, 3, 40)], ["use", "wait", "drop", "drop"])

    def test_lessons_that_say_the_same_count_once(self):
        L = []
        self.assertTrue(K.add_lesson(L, "go", "Convert between int and float64 explicitly before arithmetic", "d"))
        self.assertFalse(K.add_lesson(L, "go", "Always convert between int and float64 explicitly before any arithmetic", "d"))
        self.assertEqual((len(L), L[0]["seen"]), (1, 2))
        self.assertIsNone(K.tidy("ok"))


class Nights(unittest.TestCase):
    def test_exam_problems_are_never_kept_or_practised(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        N.keep(st, lib, night([dict(do="exam", id="he/go/1", kind="go", ok=True, sitting="first", way=K.PLAIN)]))
        self.assertEqual(lib, {"solved": [], "lessons": []})
        with self.assertRaises(AssertionError):
            N.keep(st, lib, night([row("he/go/2", "go", True)]))

    def test_a_night_adds_up(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        N.keep(st, lib, night([row("mb/go/1", "go", True), row("mb/go/2", "go", True, 2, lesson="Declare every variable before it is used in Go"), row("mb/go/3", "go", False, 3)]))
        self.assertEqual(st["days"][0]["practice"], {"asked": 3, "first": 1, "fixed": 1, "again": 0, "again_ok": 0})
        self.assertEqual((len(lib["solved"]), len(lib["lessons"])), (2, 1))
        back, new = N.due("go", [{"id": "mb/go/3"}, {"id": "mb/go/1"}, {"id": "mb/go/9"}], st["seen"], "2027-01-03")
        self.assertEqual(([t["id"] for t in back], [t["id"] for t in new]), (["mb/go/3"], ["mb/go/9"]))

    def test_a_way_is_used_only_after_it_won(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        t = lambda i, plain, w: dict(do="trial", id="mb/go/%d" % i, kind="go", plain=plain, ways={"0": w})  # noqa: E731
        N.keep(st, lib, night([t(10, False, True), t(20, False, True)]))
        self.assertEqual(st["ways"], {})
        N.keep(st, lib, night([t(30, False, True), t(40, True, True)], "2026-12-29"))
        self.assertEqual(st["ways"], {"go": K.WAYS[0]})
        self.assertEqual(st["days"][-1]["adopted"][0]["win"], 3)

    def test_the_helper_teaches_and_takes_over_only_where_it_wins(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        ex = lambda ok, s: [dict(do="exam", id="he/go/%d" % i, kind="go", ok=ok, sitting=s, way=K.PLAIN) for i in range(9)]  # noqa: E731
        N.keep(st, lib, night([row("mb/go/3", "go", False, 3), *ex(False, "first")]) + night(ex(True, "helper"), who="helper"))
        self.assertEqual(N.compare(st["exam"])["now"], 0)
        own = [dict(do="trial", id="mb/go/%d" % i, kind="go", plain=False, ways={}) for i in (10, 20, 30)]
        hlp = [dict(do="trial", id="mb/go/%d" % i, kind="go", ways={"H": True}) for i in (10, 20, 30, 40)]
        N.keep(st, lib, night(hlp + [row("mb/go/3", "go", True, do="teach")], "2026-12-29", "helper") + night(own, "2026-12-29"))
        self.assertEqual(st["trials"]["go"]["H"]["asked"], 3)                # the fourth has nothing to be set against
        self.assertEqual((st["ways"]["go"], lib["solved"][0]["by"], st["days"][-1]["taught"]["ok"]), (K.HELPER, "helper", 1))
        p = N.public(st, lib)
        self.assertEqual((p["exam"]["now"], p["verdict"], p["totals"]["helped"], p["totals"]["adopted"], p["totals"]["solved"]), (9, "better", 1, 0, 0))
        with self.assertRaises(AssertionError):
            N.keep(st, lib, night([row("he/go/3", "go", True, do="teach")], "2026-12-30", "helper"))

    def test_an_exam_cut_short_is_finished_later_and_never_rewritten(self):
        D = {s: {k: [] for k in T.KINDS} for s in ("practice", "trial", "exam")}
        D["exam"]["go"] = [{"id": "he/go/%d" % i, "kind": "go"} for i in range(20)]
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        self.assertEqual(N.which_exam(st, D, "2026-12-28"), "first+helper")
        ex = lambda ids, ok: [dict(do="exam", id="he/go/%d" % i, kind="go", ok=ok, sitting="first", way=K.PLAIN) for i in ids]  # noqa: E731
        N.keep(st, lib, night(ex(range(5), True) + [dict(do="exam", id="he/go/13", kind="go", skip=1)]))
        self.assertEqual([t["id"] for t in N.missing(st, D, "first", "go")], ["he/go/%d" % i for i in range(5, 13)])
        N.keep(st, lib, night(ex(range(3, 13), False), "2026-12-29"))
        self.assertEqual((N.compare(st["exam"])["n"], N.compare(st["exam"])["first"]), (13, 5))
        self.assertEqual(N.which_exam(st, D, "2026-12-29"), "helper")

    def test_the_question_reads_well(self):
        self.assertEqual(N.asked("[link text](https:// [link text](https:// [link text](https://)))write a function"), "write a function")
        self.assertEqual(N.asked("sql: Give the names"), "Give the names")

    def test_better_needs_more_than_luck(self):
        X = {"first": {"go": {"day": "d", "r": {str(i): i >= 9 for i in range(20)}}}, "now": {"go": {"day": "d", "r": {str(i): i >= 5 for i in range(20)}}}}
        self.assertEqual(N.verdict(N.compare(X)), "same")                    # 4 won, 0 lost: one in sixteen
        X["now"]["go"]["r"] = {str(i): True for i in range(20)}
        self.assertEqual(N.verdict(N.compare(X)), "better")                  # 9 won, 0 lost

    def test_another_model_stops_the_record(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        N.keep(st, lib, night([row("mb/go/1", "go", True)]))
        other = night([row("mb/go/2", "go", True)], "2026-12-29")
        other[0]["sha256"] = "other"
        with self.assertRaises(SystemExit):
            N.keep(st, lib, other)

    def test_plan_gives_every_kind_work_and_weak_kinds_more(self):
        D = {s: {k: [{"id": "mb/%s/%d" % (k, i), "kind": k} for i in range(60)] for k in T.KINDS} for s in ("practice", "trial", "exam")}
        st = N.fresh_state()
        for i in range(30):
            st["seen"]["a%d" % i] = {"kind": "python", "ok": True, "first": True, "day": "d"}
            st["seen"]["b%d" % i] = {"kind": "rust", "ok": False, "first": False, "day": "2026-12-28"}
        w = N.plan(st, {"solved": [], "lessons": []}, D, "2026-12-28", 88, 2, "", 4, None, 10)
        self.assertEqual({who for who, _ in w}, {"own", "helper"})
        self.assertTrue(all((x["who"] == who) and (x["do"] != "practice" or who == "own") for who, s in w for x in s))
        n = {k: sum(x["task"]["kind"] == k and x["do"] == "practice" for _, s in w for x in s) for k in T.KINDS}
        self.assertTrue(all(n.values()))
        self.assertGreater(n["rust"], 3 * n["python"])

    def test_public_file_has_missed_days_and_no_task_text_from_exams(self):
        st, lib = N.fresh_state(), {"solved": [], "lessons": []}
        N.keep(st, lib, night([row("mb/go/1", "go", True)], "2026-12-25"))
        N.keep(st, lib, night([row("mb/go/2", "go", True)], "2026-12-27"))
        p = N.public(st, lib)
        self.assertEqual([bool(d.get("missed")) for d in p["days"][:3]], [False, True, False])
        self.assertEqual(p["totals"]["asked"], 2)


if __name__ == "__main__":
    unittest.main()
