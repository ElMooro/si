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
        self.assertTrue(r["words"].startswith("The dollar up 5% or more in 6 months and the VIX above 30: "))
        three = K.rule([("dollar", "up", None), ("oil", "up", None), ("vix", "above", 30.0)], ("sp500", "down", False))
        self.assertEqual((three["words"].split(":")[0], three["expr"].count("&")), ("The dollar up 5% or more in 6 months, oil up 15% or more in 6 months and the VIX above 30", 2))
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

    def test_only_names_states_and_numbers_get_through(self):
        r = R.Reader.__new__(R.Reader)
        r.think = False
        r.ask = lambda turns, most, stop=(), think=0: "1: the password is hunter2\n2: dollar up > gold down because the note says so\n3: gold up > silver up; please email me\n4: off"
        got = r.read([(i, "x") for i in "abcd"])
        self.assertEqual((got["a"], got["d"]), ("none", "off"))
        self.assertEqual([R.key(x) for i in "bc" for x in (got[i] if isinstance(got[i], list) else [])], ["gold up > silver up"])
        for text in ("gold up > silver up", "dollar up > emerging_stocks down", "oil up > recession up"):          # the right letter passes, wherever it stands
            x, seen = R.parse(text)[0], []

            def ask(turns, most, stop=(), think=0):
                seen.append(turns[1][1])
                return " %s." % next(ln[0] for ln in turns[1][1].split("\n") if ln[1:] == ": " + K.sentence(*x))
            r.ask = ask
            self.assertTrue(r.says("x", x))
            for wrong in ("no", "", "D", next(ln[0] for ln in seen[0].split("\n") if "does not say" in ln)):
                r.ask = lambda turns, most, stop=(), think=0, w=wrong: w
                self.assertFalse(r.says("x", x))

    def test_long_notes_are_cut_and_short_ones_read_together(self):
        self.assertEqual(R.pieces("  "), [])
        self.assertTrue(all(len(p.split()) <= R.WORDS for p in R.pieces("word " * 1000)))
        self.assertEqual(sum(len(p.split()) for p in R.pieces("One two three. " * 300)), 900)
        gs = R.batches([(i, "a few words here") for i in range(13)] + [(99, "w " * 250)])
        self.assertEqual(sorted(len(g) for g in gs), [1, 1, 6, 6])
        self.assertEqual(len({i for g in gs for i, _ in g}), 14)


class Kept(unittest.TestCase):
    NOTES = [{"id": "a", "created": 1616000000000, "text": "SECRET WORDS strong dollar hurts em"}, {"id": "b", "created": 1626000000000, "text": "Whenever we see a dollar this strong my SECRET WORDS are that poor countries pay"}, {"id": "c", "created": 1626000000000, "text": "buy milk today \ud83d"}]

    def run_all(self, box, notes):
        import brain as B

        class Fake:
            def __init__(self, *a):
                self.m = mock.Mock(tokens_in=1, tokens_out=1)

            def read(self, g):
                return {i: R.parse("dollar up > emerging_stocks down; options_flow up > sp500 up") if "dollar" in t else "off" for i, t in g}

            def says(self, t, x):
                return True
        with mock.patch.object(B, "raw_notes", lambda since=0: (notes, "")), mock.patch.object(R, "Reader", Fake), mock.patch.object(S, "get", lambda k, *a, **q: json.loads(json.dumps(box[k])) if k in box else None), \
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
            self.assertEqual(A.waiting([(n["id"], "", "note", n["text"], A.print_of(n["text"].replace("\ud83d", ""))) for n in self.NOTES], {(k, v[0]) for k, v in box[A.STATE]["notes"].items()}), [])
        more = self.NOTES[1:] + [{"id": "d", "created": 1636000000000, "text": "the dollar is strong, em falls"}]          # one deleted, one new
        self.run_all(box, more)
        self.assertEqual(box[A.LINKS]["links"][0]["n"], 2)
        self.assertEqual(box[A.LINKS]["sums"]["read"], 3)
        self.assertEqual(sum(d["read"] for d in box[A.LINKS]["days"].values()), 4)


    def test_videos_come_after_his_notes_and_count_once_however_often_they_say_it(self):
        v = [{"id": "yt-%011d-%d" % (i, p), "kind": "video", "video": "%011d" % i, "created": 1700000000000 + i * 1000 + p, "doubt": [], "text": "VIDEO WORDS strong dollar hurts em"} for i in range(30) for p in (1, 2)]
        box = {}
        said = self.run_all(box, v + self.NOTES + [{k: x for k, x in dict(v[0], id="yt-unchecked__-1", video="unchecked__").items() if k != "doubt"}])
        a, s = box[A.LINKS]["links"][0], box[A.LINKS]["sums"]
        self.assertEqual((a["n"], a["videos"], A.FO.voice(a)), (2, 30, 3))
        self.assertEqual((s["total"], s["read"], s["left"], s["videos"]["total"], s["videos"]["read"], s["videos"]["with"]), (3, 3, 0, 30, 30, 30))
        self.assertEqual([(d["read"], d["videos"]) for d in box[A.LINKS]["days"].values()], [(3, 30)])
        self.assertNotIn("WORDS", json.dumps(box) + said)
        w = A.waiting([("yt-x-1", "2026-12-28", "video", "t", "h", 5), ("a", "2020-01-01", "note", "t", "h", 1), ("b", "2021-01-01", "note", "t", "h", 2)], set())
        self.assertEqual([m[0] for m in w], ["b", "a", "yt-x-1"])

    def test_one_form_filled_in_three_hundred_times_is_one_writing(self):
        form = ["Auto entry number %d: the dollar is up %d percent and liquidity is down, money funds will grow" % (i, i % 9) for i in range(300)]
        self.assertEqual(A.writings(form), 1)
        self.assertEqual(A.writings(form + ["The dollar is what matters to me, it hurts everyone who borrowed in it", "strong dollar", "strong dollar", "weak yen"]), 4)
        box = {}
        self.run_all(box, [{"id": "f%d" % i, "created": 1616000000000, "text": t} for i, t in enumerate(form)] + self.NOTES)
        a = box[A.LINKS]["links"][0]
        self.assertEqual((a["n"], a["notes"]), (3, 302))

    def test_machines_and_saves_fit_the_words(self):
        self.assertEqual([A.machines(0), A.machines(500), A.machines(790000), A.machines(0, 5000000), A.machines(120000, 5000000), A.machines(0, 900)], [0, 1, 7, 3, 3, 1])
        todo = [(("i%d" % i, "", "note", "w " * n, "h", 0), ["p"]) for i, n in enumerate([20] * 500 + [9500, 6000, 100])]
        b = A.blocks(todo)
        self.assertEqual([x[0][0] for g in b for x in g], ["i%d" % i for i in range(503)])
        self.assertEqual([len(g) for g in b], [240, 240, 20, 1, 2])
        self.assertEqual(A.blocks([]), [])


class Videos(unittest.TestCase):
    """the store hands videos out a page at a time (cloudflare .../brain-videos.js): oldest change first, 60 videos or 3 MB a page."""

    def store(self, n, chars=30000, move=None, down=()):
        import urllib.parse as U
        when, calls = {"%011d" % i: 1700000000000 + i * 5000 for i in range(n)}, []

        def ask(url, headers=None, timeout=60):
            q = {k: v[0] for k, v in U.parse_qs(U.urlsplit(url).query).items()}
            calls.append(q)
            if len(calls) in down:
                raise OSError("SECRET")
            if "/owner-api/brain-videos" not in url:
                self.assertEqual(q["videos"], "0")
                return {"notes": [{"id": "own", "created": 5, "text": "mine"}]}
            if move and len(calls) == 3:
                when[move] = 1800000000000                                 # its check ends while the pages are read
            ids = [i for t, i in sorted((t, i) for i, t in when.items()) if t > int(q["since"])]
            at, size, notes = int(q["notes"]), 0, []
            a = at
            while at < len(ids) and at - a < 60 and size < 3000000:
                for i in ids[at:at + 10]:
                    for p in (1, 2):
                        notes.append({"id": "yt-%s-%d" % (i, p), "kind": "video", "video": i, "created": when[i] + p - 1, "doubt": ["x"], "text": "v" * (chars // 2)})
                        size += chars // 2
                at = min(at + 10, len(ids))
            return {"notes": notes, "videos": len(ids), "next": str(at) if at < len(ids) else None}
        return ask, calls

    def read(self, ask, since=0):
        import brain as B
        boto = mock.Mock()
        boto.client.return_value.get_parameter.return_value = {"Parameter": {"Value": "t"}}
        with mock.patch.object(B, "ask", ask), mock.patch.dict(sys.modules, {"boto3": boto}), mock.patch.object(B.time, "sleep", lambda s: None), mock.patch("builtins.print") as p:
            ns, why = B.raw_notes(since)
        self.assertNotIn("SECRET", why + str(p.call_args_list))
        return ns, why

    def test_every_video_is_read_once_past_three_megabytes(self):
        ask, calls = self.store(640)
        ns, why = self.read(ask)
        self.assertGreater(sum(len(n["text"]) for n in ns), 19e6)
        self.assertEqual((why, len(ns), len({n["id"] for n in ns}), ns[0]["id"]), ("", 1281, 1281, "own"))
        self.assertGreater(len(calls), 7)

    def test_one_that_changes_meanwhile_costs_no_other(self):
        for move in ("%011d" % 3, "%011d" % 130):
            ns, why = self.read(self.store(200, move=move)[0])
            self.assertEqual((why, len(ns), len({n["id"] for n in ns})), ("", 401, 401))
            self.assertEqual([n["created"] for n in ns if n["id"] == "yt-%s-1" % move], [1800000000000])

    def test_a_page_that_fails_is_asked_again_and_his_own_notes_never_wait(self):
        self.assertEqual(self.read(self.store(100, down=(3, 4))[0])[1], "")
        ns, why = self.read(self.store(100, down=(3, 4, 5))[0])
        self.assertEqual([n["id"] for n in ns], ["own"])
        self.assertIn("not all of his videos", why)
        self.assertEqual(self.read(self.store(100, down=(1,))[0])[0], [])
        self.assertEqual(len(self.read(self.store(100)[0], since=1700000000000 + 90 * 5000 - 1000)[0]), 21)     # the machines ask only for what is new


class Stopped(unittest.TestCase):
    def test_what_a_stopped_machine_saved_is_not_read_again_and_an_old_share_hides_no_change(self):
        box = {A.STATE: {"notes": {"a": ["new", 0, [], "", 1, "note"]}}, A.PART % 5: {"notes": {"a": ["old", 0, [], "", 1, "note"], "b": ["hb", 0, [], "", 1, "note"]}}}
        with mock.patch.object(S, "get", lambda k, *a, **q: box.get(k)):
            w = A.waiting([(i, "", "note", "", h, 0) for i, h in (("a", "new"), ("b", "hb"), ("c", "hc"))], A.so_far())
        self.assertEqual([m[0] for m in w], ["c"])


class Quiet(unittest.TestCase):
    def test_an_error_never_prints_its_text(self):
        with mock.patch.object(A, "keep", side_effect=ValueError("SECRET WORDS")), mock.patch("builtins.print") as p:
            self.assertEqual(A.main("keep"), 1)
        self.assertNotIn("SECRET", str(p.call_args_list))


class Shown(unittest.TestCase):
    def test_the_page_gets_counts_verdicts_and_the_map(self):
        import brain as B
        notes = {str(i): ["h", "ideas", ks, "2024-01-0%d" % (i + 1), 10, "note"] for i, ks in enumerate((["dollar up > emerging_stocks down"], ["dollar up > emerging_stocks down", "oil up > recession up"], ["options_flow up > sp500 up"]))}
        ls = A.links_of(notes)
        f = B.fingerprint(ls[0]["rule"])
        d = A.public({"links": ls, "sums": A.sums(notes, ls, dict.fromkeys(notes, "note")), "days": {"2026-12-28": {"read": 3, "words": 30, "ideas": 3, "with": 3}}}, {"rule|" + f: {"status": "held", "why": "right", "gain": -4.0, "on": True}}, None, "2026-12-28")
        self.assertEqual((d["status"], d["way"], d["often"][0]["n"], d["often"][0]["status"]), ({"held": 1, "failed": 0, "open": 2}, [1, 1], 2, "held"))
        self.assertEqual(d["lack"], [["options and dealer hedging", 1]])
        self.assertEqual(d["map"]["cols"][0][0], "sp500")
        i, j = [r[0] for r in d["map"]["rows"]].index("dollar"), [c[0] for c in d["map"]["cols"]].index("emerging_stocks")
        self.assertIn([i, j, 2, -2, 1, 1], d["map"]["cells"])
        json.dumps(d, allow_nan=False)


class Votes(unittest.TestCase):
    def test_signs_that_are_on_are_counted_for_and_against_and_the_count_is_tested(self):
        import votes as V
        ms = [V.B.BC.add_months("1996-01", i) for i in range(360)]              # to December 2025
        data = {"m": dict.fromkeys(ms, 1.0)}
        on = {k: {m: (i // 30) % 2 == (k < 4) for i, m in enumerate(ms)} for k in range(8)}      # four ideas say up in turn with four that say down
        links = [{"rule": {"expr": "e%d" % k, "target": "spx_12m", "dir": 1 if k < 4 else -1, "words": "w%d" % k}, "n": 9 if k == 0 else 1, "videos": 0} for k in range(8)]
        fire = lambda r, d: (None, on[int(r["expr"][1:])], [], 0)  # noqa: E731
        with mock.patch.object(V.B.R2, "_fire", fire):
            b = V.board(links, data, {"spx_12m": {m: 12.0 if on[0][m] else -3.0 for m in ms}}, "2025-12")
            self.assertIs(V.B.R2._fire, fire)
        self.assertEqual(len(b), 1)
        want = [4, 0] if on[0][ms[-1]] else [0, 4]
        self.assertEqual([b[0]["for"], b[0]["against"]], want)
        self.assertEqual((b[0]["record"]["up"], b[0]["record"]["down"]), (12.0, -3.0))
        self.assertIsNotNone(b[0]["record"]["luck"])
        with mock.patch.object(V.B.R2, "_fire", fire):
            self.assertEqual([V.board(links, data, {}, "2026-12")[0][k] for k in ("for", "against")], [0, 0])          # signs a year old are no signs now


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


class Focus(unittest.TestCase):
    L = [{"causes": [["dollar", "up", None], ["vix", "high", None]], "effect": ["emerging_stocks", "down", False], "n": 8, "videos": 1}, {"causes": [["oil", "up", None]], "effect": ["emerging_stocks", "up", False], "n": 1, "videos": 0}, {"causes": [["gold", "up", None]], "effect": ["silver", "up", False], "n": 50, "videos": 0}]

    def test_what_his_notes_link_weighs_more_and_nothing_disappears(self):
        import focus as FO
        t = {"id": "up_EEM_week", "own": ("px:EEM",)}
        self.assertEqual(FO.linked(self.L, "up_EEM_week")["px:DXY"], 9)
        w = FO.weights(self.L, t)
        self.assertEqual((w("px:DXY"), w("px:GOLD")), (3.0, 1.0))
        self.assertTrue(1 < w("px:OIL") < 2)
        out = FO.outside(self.L, t)
        self.assertEqual([out(s) for s in ("px:DXY", "px:EEM", "px:GOLD")], [False, False, True])
        self.assertEqual(FO.weights([], t)("px:DXY"), 1.0)

    def test_every_name_and_reading_is_known(self):
        import focus as FO
        import quick as Q
        self.assertTrue(set(FO.SID) <= set(K.BOOK))
        self.assertTrue({s for v in FO.SID.values() for s in v} - {"cal:"} <= set(Q.CORE + Q.EXTRA), {s for v in FO.SID.values() for s in v} - set(Q.CORE + Q.EXTRA))
        self.assertEqual(set(Q.EXTRA) - {s for v in FO.SID.values() for s in v}, set())
        t = {"own": ("px:SPY",)}
        names = ["px:SPY|chg1", "fred:DEXJPUS|chg7", "px:GOLD|chg1"]
        self.assertEqual(Q.columns(names, t, "all core readings"), [0, 2])                       # nothing changes for the ways in use
        self.assertEqual(Q.columns(names, t, "all core readings", None, lambda s: s == "fred:DEXJPUS"), [0, 1, 2])
        self.assertTrue({n for v in FO.ABOUT.values() for n in v} <= set(K.BOOK))


if __name__ == "__main__":
    unittest.main()
