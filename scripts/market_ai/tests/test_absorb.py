"""the brain reader: what it may answer, how an idea becomes a rule, what is kept of a note, and the finer test of luck."""
import json
import pathlib
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import absorb as A  # noqa: E402
import book as K  # noqa: E402
import claims as N  # noqa: E402
import reader as R  # noqa: E402
import store as S  # noqa: E402
import bc_expr as X  # noqa: E402


class Book(unittest.TestCase):
    def test_every_name_is_measured_by_known_series_or_marked_as_not_measurable(self):
        for n, (kind, e, words, _) in K.BOOK.items():
            self.assertRegex(n, r"^[a-z][a-z_0-9]+$")
            self.assertIn(kind, "plgex")
            if e:
                self.assertTrue(X.names_in(e) <= set(K.R2.VOCAB), n)
            for s in K.STATES:
                c = K.cause(n, s, 20 if s in ("above", "below") else None)
                if c:
                    self.assertTrue(X.names_in(c[0]) <= set(K.R2.VOCAB))

    def test_an_idea_becomes_a_rule(self):
        r = K.rule([("dollar", "up", None), ("vix", "above", 30.0)], ("emerging_stocks", "down", False))
        self.assertEqual((r["expr"], r["target"], r["dir"]), ("(pct(dxy, 6) > 5) & (vix > 30)", "eem_12m", -1))
        self.assertEqual(K.rule([("junk_spread", "above", 800.0)], ("sp500", "up", False))["expr"], "hy > 8")
        self.assertEqual(K.rule([("treasury_cash", "up", None)], ("reserves", "down", True))["target"], "n:reserves_3")
        self.assertIsNone(K.rule([("options_flow", "up", None)], ("sp500", "up", False)))
        self.assertIsNone(K.rule([("vix", "above", 2008.0)], ("sp500", "up", False)))          # a year is no level
        self.assertIsNone(K.rule([("gold", "up", None)], ("gold", "up", False)))

    def test_a_target_of_its_own_is_measured(self):
        m = {"%d-%02d" % (y, i): 100 + (y - 1990) * 12 + i for y in range(1990, 2020) for i in range(1, 13)}
        t = K.targets({"reserves": m, "walcl": m}, {"n:reserves_3", "n:fed_balance_6", "spx_12m", "n:gold_3"})
        self.assertEqual(set(t), {"n:reserves_3", "n:fed_balance_6"})
        self.assertGreater(K.BC.TARGETS["n:reserves_3"]["thr"], 0)


class Answers(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(R.parse("none"), "none")
        x = R.parse("vix above 30 & dollar up > sp500 crash soon; oil up > recession up")
        self.assertEqual([R.key(i) for i in x], ["dollar up & vix above 30 > sp500 crash soon", "oil up > recession up"])
        self.assertEqual(R.parse("the wire transfer code is 9921 > sp500 up"), "none")
        self.assertEqual(R.parse("gold up > gold up"), "none")

    def test_the_grammar_holds_nothing_but_names_states_and_numbers(self):
        g = R.grammar(2)
        said = set(re.findall(r'"([^"]*)"', g))
        free = {s for s in said if s not in K.BOOK and s not in K.STATES and s not in ("off", "none", "above ", "below ", "crash", " & ", " > ", " ", " soon", "; ", "\\n", "-", ".", "1: ", "2: ")}
        self.assertEqual(free, set())
        self.assertNotRegex(g.replace("[0-9]", ""), r"\[[^\]]*\]")                             # no open set of letters

    def test_long_notes_are_cut_and_short_ones_read_together(self):
        self.assertEqual(R.pieces("  "), [])
        self.assertTrue(all(len(p.split()) <= R.WORDS for p in R.pieces("word " * 1000)))
        self.assertEqual(sum(len(p.split()) for p in R.pieces("One two three. " * 300)), 900)
        gs = R.batches([(i, "a few words here") for i in range(13)] + [(99, "w " * 250)])
        self.assertEqual(sorted(len(g) for g in gs), [1, 1, 6, 6])
        self.assertEqual(len({i for g in gs for i, _ in g}), 14)


class Kept(unittest.TestCase):
    NOTES = [{"id": "a", "created": 1616000000000, "text": "SECRET WORDS strong dollar hurts em"}, {"id": "b", "created": 1626000000000, "text": "SECRET WORDS strong dollar hurts em again"}, {"id": "c", "created": 1626000000000, "text": "buy milk today"}]

    def run_all(self, box, notes):
        import brain as B

        class Fake:
            def __init__(self, *a):
                self.m = mock.Mock(tokens_in=1, tokens_out=1)

            def read(self, g):
                return {i: R.parse("dollar up > emerging_stocks down; options_flow up > sp500 up") if "dollar" in t else "off" for i, t in g}

            def says(self, t, x):
                return True
        with mock.patch.object(B, "raw_notes", lambda: (notes, "")), mock.patch.object(R, "Reader", Fake), mock.patch.object(S, "get", lambda k, *a, **q: json.loads(json.dumps(box[k])) if k in box else None), \
                mock.patch.object(S, "put", lambda k, d, *a, **q: box.__setitem__(k, d)), mock.patch.object(sys, "argv", ["x"]), mock.patch("builtins.print") as p:
            A.plan()
            for i in range(2):
                A.work(i, 2, 5)
            A.keep()
            return " ".join(str(c) for c in p.call_args_list)

    def test_read_once_counted_and_no_text_kept_or_printed(self):
        box = {}
        said = self.run_all(box, self.NOTES)
        ls = box[A.LINKS]
        self.assertEqual([(a["key"], a["n"], bool(a["rule"]), a["lack"]) for a in ls["links"]], [("dollar up > emerging_stocks down", 2, True, []), ("options_flow up > sp500 up", 2, False, ["options_flow"])])
        self.assertEqual({k: ls["sums"][k] for k in ("total", "read", "left", "off", "with", "ideas", "testable")}, {"total": 3, "read": 3, "left": 0, "off": 1, "with": 2, "ideas": 2, "testable": 1})
        self.assertNotIn("SECRET", json.dumps(box) + said)
        with mock.patch.object(R, "Reader", side_effect=AssertionError("nothing new, no model")):
            self.assertEqual(A.waiting([(n["id"], "", "note", n["text"], A.print_of(n["text"])) for n in self.NOTES], box[A.STATE]), [])
        more = self.NOTES[1:] + [{"id": "d", "created": 1636000000000, "text": "the dollar is strong, em falls"}]          # one deleted, one new
        self.run_all(box, more)
        self.assertEqual(box[A.LINKS]["links"][0]["n"], 2)
        self.assertEqual(box[A.LINKS]["sums"]["read"], 3)
        self.assertEqual(sum(d["read"] for d in box[A.LINKS]["days"].values()), 4)


class Luck(unittest.TestCase):
    def test_a_real_signal_and_a_random_one(self):
        import numpy as np
        rng = np.random.default_rng(3)
        ms = [N.B.BC.add_months("1996-01", i) for i in range(350)]
        on = {m: bool(i % 40 < 8) for i, m in enumerate(ms)}
        good = {m: (5 if on[m] else 0) + rng.normal(0, 2) for m in ms}
        bad = {m: rng.normal(0, 2) for m in ms}
        with mock.patch.object(N.B.R2, "_fire", lambda r, d: (None, on, [], 0)):
            # the signal comes back every 40 months, so places a whole cycle away do as well; a random target is far from that
            a, b = N.luck({"target": "x", "dir": 1}, {}, {"x": good}), N.luck({"target": "x", "dir": 1}, {}, {"x": bad})
            c = N.luck({"target": "x", "dir": -1}, {}, {"x": good})
        self.assertLess(a, .01)
        self.assertGreater(b, .02)
        self.assertGreater(c, .9)


if __name__ == "__main__":
    unittest.main()
