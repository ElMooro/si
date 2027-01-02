import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import build as B  # noqa: E402
import rent as R  # noqa: E402

TURNS = [("system", "s"), ("user", "u" * 100)]


def answer(cost=.001, text="x"):
    return 200, {"choices": [{"message": {"content": text}, "finish_reason": "stop"}], "usage": {"cost": cost, "prompt_tokens": 1, "completion_tokens": 1}}


class Money(unittest.TestCase):
    def purse(self, d=None):
        self.saved = []
        return R.Purse(lambda: d, lambda x: self.saved.append(json.loads(json.dumps(x))))

    def test_never_past_the_limit(self):
        for cost in (.0001, R.worst(TURNS, R.MOST["exam"]), None):           # cheap, as dear as can be, and unknown
            p, n = self.purse(), []

            def send(doc):
                n.append(1)
                return answer(cost)
            _, why = R.batch(p, send, [(str(i), TURNS) for i in range(5000 if cost != .0001 else 200)], "exam")
            self.assertLessEqual(p.spent("exam"), R.TEST["exam"] + 1e-9)
            self.assertTrue(all(sum(c["usd"] for c in s["calls"]) + s["held"].get("exam", 0) <= R.TEST["exam"] + 1e-9 for s in self.saved))
            self.assertEqual(bool(why), cost != .0001)
        self.assertLessEqual(sum(R.TEST.values()), 1.0)

    def test_the_long_flow_never_passes_its_limit(self):
        self.assertLessEqual(sum(R.POTS.values()), 45)                       # his yes was to $45
        for cost in (.0001, R.worst(TURNS, R.MOST["lessons"]), None):
            p, n = self.purse(), []

            def send(doc):
                n.append(1)
                return answer(cost)
            got, why = R.flow(p, send, [(str(i), TURNS) for i in range(2000)], "lessons")
            self.assertLessEqual(p.spent("lessons"), R.LESSONS["lessons"] + 1e-9)
            self.assertTrue(all(sum(c["usd"] for c in s["calls"]) <= R.LESSONS["lessons"] + 1e-9 for s in self.saved))
            self.assertGreater(self.saved[0]["held"]["lessons"], 0)          # held before the first one is sent
            self.assertEqual(bool(why), cost != .0001)
            self.assertEqual(p.d["held"], {})
            self.assertEqual(len(p.d["calls"]), len(n))
        n.clear()
        got, why = R.flow(self.purse(), lambda d: (n.append(1), (402, None))[1], [(str(i), TURNS) for i in range(500)], "lessons")
        self.assertTrue(why and not got and len(n) <= 2 * R.AT_ONCE["lessons"])

    def test_held_before_sent_and_kept_after_a_crash(self):
        p = self.purse()

        def send(doc):
            self.assertGreater(self.saved[-1]["held"]["exam"], 0)
            raise KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            R.batch(p, send, [("a", TURNS)], "exam")
        self.assertAlmostEqual(R.Purse(lambda: self.saved[-1], None).spent("exam"), R.worst(TURNS, R.MOST["exam"]))

    def test_no_answer_counts_as_the_dearest(self):
        p = self.purse()
        got, _ = R.batch(p, lambda d: (0, None), [("a", TURNS)], "exam")
        self.assertEqual(got, {"a": ""})
        self.assertAlmostEqual(p.spent("exam"), 3 * R.worst(TURNS, R.MOST["exam"]))

    def test_refusals_stop(self):
        for code in (401, 402, 403, 404):
            n = []
            with self.assertRaises(R.Stop):
                R.batch(self.purse(), lambda d: (n.append(1), (code, None))[1], [(str(i), TURNS) for i in range(40)], "exam")
            self.assertLessEqual(len(n), R.AT_ONCE["exam"])
        with self.assertRaises(R.Stop):
            R.batch(self.purse(), lambda d: answer(.02), [("a", TURNS)], "exam")

    def test_nothing_after_the_test_without_a_ceiling(self):
        p = self.purse()
        self.assertEqual(p.fits("work", [.000001]), 0)
        p.d["ceiling"] = 6
        p.d["calls"] = [{"for": "work", "at": R.month() + "-01", "usd": 5.9}, {"for": "work", "at": "2020-01-01", "usd": 50}, {"for": "exam", "at": R.month(), "usd": .4}]
        self.assertEqual(p.fits("work", [.05, .05, .05]), 2)

    def test_what_is_sent(self):
        b = R.body(TURNS, "programs")
        self.assertEqual(b["provider"]["data_collection"], "deny")
        self.assertEqual(b["provider"]["max_price"], R.PRICE)
        self.assertLessEqual(b["max_tokens"] * R.PRICE["completion"] / 1e6, .05)

    def test_the_key_is_in_no_error(self):
        old, R.URL = R.URL, "https://127.0.0.1:9/x"
        try:
            self.assertEqual(R.post("sk-secret", {}, 2), (0, None))
        finally:
            R.URL = old


class Programs(unittest.TestCase):
    def test_files(self):
        t = "Here:\n=== a/b.py ===\n```python\nprint('```')\n```\n\n**=== c.js ===**\n````js\nx\n```\ny\n````\n=== ../evil.py ===\n```\nz\n```\n"
        self.assertEqual(B.files_of(t, "budget"), {"a/b.py": "print('```')\n", "c.js": "x\n```\ny\n"})
        self.assertEqual(B.files_of("```python\nx = 1\n```", "budget"), {"budget.py": "x = 1\n"})
        self.assertEqual(B.files_of("=== budget.py ===\n```python\nx = 1", "budget"), {"budget.py": "x = 1"})
        for p in B.IDS:
            for s in range(1, B.steps(p) + 1):
                self.assertEqual({n: x.rstrip("\n") for n, x in B.files_of(B.listing(B.ref(p, s)), p).items()}, {n: x.rstrip("\n") for n, x in B.ref(p, s).items()})

    def test_the_model_never_hears_of_hidden_checks(self):
        old, B.check = B.check, lambda p, s, f: {"shown": [], "hidden": 1, "n": 3, "names": ["secret_check"], "built": False}
        try:
            x = B.take(B.fresh(["budget"])[0], "```\nx\n```")
        finally:
            B.check = old
        self.assertTrue(x["over"] and not x["built"] and x["changed"] is False)
        self.assertNotIn("secret", x["said"])

    def test_repairs_end(self):
        old, B.check = B.check, lambda p, s, f: {"shown": ["no"], "hidden": 0, "n": 1, "names": ["a"], "built": False}
        try:
            x, n = B.fresh(["logs"])[0], 0
            while not x["over"]:
                B.take(x, "```\nx\n```")
                n += 1
        finally:
            B.check = old
        self.assertEqual(n, 6)

    def test_requests_hold_nothing_of_the_answer(self):
        for p in B.IDS:
            text = " ".join(t for _, t in B.turns(p, 1, {}, ""))
            self.assertNotIn("def main", text)
            self.assertEqual(sum(B.steps(p) == 2 for p in B.IDS), 6)
            self.assertTrue(B.read(p, "ask.txt") and B.ref(p))


if __name__ == "__main__":
    unittest.main()
