import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import invent as V  # noqa: E402

GOOD = """=== EXERCISE ===
%s
Input: a number n. Output: twice n.
=== SOLUTION ===
```go
code
```
=== INPUTS ===
```
1
```
```
2
```
```
3
```""" % ("A ferry carries n crates and comes back with the same number again; say how many crates it moved in all. " * 3)


class Invent(unittest.TestCase):
    def test_a_made_up_problem_needs_all_its_parts(self):
        t = V.parts(GOOD, "new/go/1", "go")
        self.assertEqual((t["shelf"], t["judge"], len(t["ins"]), t["made"]), ("practice", "stdio", 3, "code\n"))
        for bad in ("", GOOD.replace("=== INPUTS ===", ""), GOOD.replace("```\n3\n```", ""), GOOD.replace("```go", "")):
            self.assertIsNone(V.parts(bad, "x", "go"))

    def test_the_check_comes_from_running_it_and_must_say_something(self):
        t = V.parts(GOOD, "new/go/1", "go")
        got = V.settle(t, lambda lang, code, i: (True, "", str(2 * int(i))))
        self.assertEqual(got["cases"], [["1\n", "2"], ["2\n", "4"], ["3\n", "6"]])
        self.assertNotIn("made", got)
        self.assertIsNone(V.settle(t, lambda lang, code, i: (True, "", "same")))
        self.assertIsNone(V.settle(t, lambda lang, code, i: (False, "error", "")))

    def test_nothing_like_an_exam_problem(self):
        t = V.parts(GOOD, "new/go/1", "go")
        self.assertTrue(V.close(t, [V.grams("A ferry carries n crates and comes back with the same number again; say how many crates")]))
        self.assertFalse(V.close(t, [V.grams("Return the longest word in a list of words, and the first one when there are several of them")]))


if __name__ == "__main__":
    unittest.main()
