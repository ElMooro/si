"""Grades, post-mortems, tested changes, repairs and what may count as learned - on invented numbers and an invented store."""
import time
import unittest
from datetime import datetime, timezone
from unittest import mock

import numpy as np

import brain as B
import claims as N
import health as HL
import misses as MS
import quick as K
import school as Z
import series as Q
import store as S
from tests.test_quick import world


class Fake:
    """a store in memory: written once stays written once."""

    def __init__(self):
        self.d = {}

    def get(self, k, bucket=None, default=None):
        return self.d.get(k, default)

    def put(self, k, v, bucket=None, max_age=0, once=False):
        if once and k in self.d:
            return False
        self.d[k] = v
        return True

    def names(self, p, bucket=None):
        return [k for k in self.d if k.startswith(p)]

    def on(self):
        return mock.patch.multiple(S, get=self.get, put=self.put, names=self.names, get_npz=self.get, put_npz=lambda k, **a: self.put(k, a))


def row(p, base, y, **k):
    return dict({"id": "vix_day", "p": p, "base": base, "first": base, "y": y, "x": .5, "z": 1.0, "st": "firm", "to": "2026-01-02", "as_of": "2026-01-01", "h": "day", "subject": "risk", "tr": {}}, **k)


class Misses(unittest.TestCase):
    def test_a_miss_is_a_lean_the_wrong_way(self):
        self.assertIs(MS.right(row(.60, .5, 0)), False)
        self.assertIs(MS.right(row(.40, .5, 0)), True)
        self.assertIsNone(MS.right(row(.51, .5, 0)))

    def test_wrong_unlucky_rare_or_a_guess(self):
        was = {"n": 900, "right": .62, "usual": .5}
        self.assertEqual(MS.verdict(row(.6, .5, 0), was, (5, 3))[0], MS.UNLUCKY)
        self.assertEqual(MS.verdict(row(.6, .5, 0, z=-3.1), was, (5, 3))[0], MS.RARE)
        self.assertEqual(MS.verdict(row(.6, .5, 0), was, (40, 14))[0], MS.WRONG)
        self.assertEqual(MS.verdict(row(.6, .5, 0), dict(was, right=.505), (5, 3))[0], MS.GUESS)
        self.assertEqual(MS.verdict(row(.6, .5, 0), None, (0, 0))[0], MS.GUESS)

    def test_the_readings_that_misled_are_the_ones_that_pushed_that_way(self):
        c = {"why": {"readings": [["the VIX", 1], ["gold", -1], ["oil", 1]], "groups": [["Volatility", .5, 1]]}, "recipe": "small trees"}
        self.assertEqual(MS.misled(c, row(.6, .5, 0)), (["the VIX", "oil"], ["gold"]))
        self.assertEqual(MS.change(MS.UNLUCKY, c, row(.6, .5, 0)), "without Volatility")
        self.assertEqual(MS.change(MS.RARE, c, row(.6, .5, 0)), "say the usual odds in storms")

    def test_a_change_must_help_on_both_parts_and_beat_luck(self):
        self.assertEqual(MS.decide({"early": .01, "late": .01, "luck": .001}, 10), "trial")
        self.assertEqual(MS.decide({"early": .01, "late": .01, "luck": .02}, 10), "hint")
        self.assertEqual(MS.decide({"early": -.01, "late": .01, "luck": .0005}, 10), "out")
        self.assertEqual(MS.decide(None, 1), "out")


class School(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        P, *_ = world(n=3200)
        days = K.rows(P)
        X, names = K.table(P, days)
        ts = [t for t in K.targets(P, days) if t["id"] in ("vix_day", "up_SPY_week")]
        Z.W.update(P=P, ser=P["ser"], days=days, X=X, names=names, ts=ts, storm=MS.storms(P, days))
        cls.st = {"recipe": {}, "tests": {}, "trials": {}, "adopted": {}, "said": {}, "misses": [], "switches": [], "rests": {}, "closed": [], "day": "2026-01-05"}
        cls.cur, cls.rec, cls.raws = Z.study(cls.st)
        Z.W.update(cur=cls.cur, rec=cls.rec, recipe=cls.st["recipe"])

    def test_one_round_predict_grade_explain_and_test(self):
        f, days = Fake(), Z.W["days"]
        with f.on():
            calls, docs = Z.predict(self.st, self.cur, self.rec, self.raws, None, "2026-12-24", None)
            self.assertEqual({c["id"] for c in calls}, {"vix_day", "up_SPY_week"})
            self.assertTrue(all(0 < c["odds"] < 1 and c["why"]["readings"] for c in calls))
            self.assertEqual({c["until"] for c in calls}, {"2026-12-28", "2026-12-31"})
            a = Q.ds(days[-30])                                             # the same, as if it had been made thirty days ago
            f.put(Z.CALLS % a, {"as_of": a, "calls": [dict(c, odds=.9 if Z.W["ts"][[t["id"] for t in Z.W["ts"]].index(c["id"])]["y"][-30] == 0 else .1, until=Q.ds(days[-20])) for c in calls]})
            done = {}
            fresh = Z.grade_all(self.st, done, "2026-01-05")
            self.assertEqual(len(fresh), 2)
            self.assertIn(a, self.st["closed"])
            self.assertEqual(Z.grade_all(self.st, done, "2026-01-06"), [])      # graded once
            ask = Z.explain(self.st, done, fresh, self.cur, "2026-01-05")
            self.assertEqual(len(ask), 2)
            t, k = next(t for t in Z.W["ts"] if t["id"] == "vix_day"), a + "|vix_day"
            real, near = MS.grade, Q.ds(Q.dn(done[k]["to"]) + 2)
            settled = lambda move: mock.patch.object(Z.MS, "grade", lambda u, i, c: dict(real(u, i, c), **move) if u is t else real(u, i, c))  # noqa: E731
            with settled({"x": .5}):                                        # the close was settled later: the grade follows, once, only for a few days
                self.assertEqual(Z.grade_all(self.st, done, "2026-06-05"), [])
                self.assertNotEqual(done[k]["x"], .5)
                self.assertEqual(Z.grade_all(self.st, done, near), [])
                self.assertEqual((done[k]["x"], [m["x"] for m in self.st["misses"] if m["id"] == "vix_day"]), (.5, [.5]))
            with settled({"y": 1 - done[k]["y"]}):                          # on the other side: it was right after all, so its miss goes
                self.assertEqual(len(Z.grade_all(self.st, done, near)), 1)
                self.assertEqual([m["id"] for m in self.st["misses"]], ["up_SPY_week"])
            again = Z.grade_all(self.st, done, near)
            self.assertEqual(len(again), 1)
            Z.explain(self.st, done, again, self.cur, near)
            self.assertEqual(len(self.st["misses"]), 2)
            for m in self.st["misses"]:
                self.assertIn(m["verdict"], (MS.UNLUCKY, MS.WRONG, MS.RARE, MS.GUESS))
                self.assertTrue(m["why"] and m["change"])
            n, new, left = Z.try_changes(self.st, ask, "2026-01-05", 0)
            self.assertEqual(n, 0)                                          # no time left, nothing tried
            n, new, left = Z.try_changes(self.st, ask[:1], "2026-01-05", time.time() - Z.T0 + .1)
            self.assertGreaterEqual(n, 1)
            self.assertEqual(new, [])                                       # random numbers teach nothing
            waits = lambda n, was, what=Z.FO.MORE: (Z.W.update(links=[0] * n), self.st["tests"].update({"%s|%s" % (t["id"], what): {"day": "2026-01-05", "writings": was} for t in Z.W["ts"]}), Z.try_changes(self.st, [("vix_day", what)], "2026-01-05", 0)[2])[2]  # noqa: E731
            with mock.patch.object(Z.MS, "menu", lambda *a: []):
                self.assertEqual([waits(100, 90), waits(120, 90), waits(120, None), waits(120, 90, "half as sure")], [0, 1, 1, 0])     # a quarter more ideas from his notes: his way is tested again
            Z.W["links"] = None

    def test_a_prediction_is_never_made_after_the_open(self):
        self.assertEqual(Z.next_open("2026-12-24"), datetime(2026, 12, 28, 14, 30, tzinfo=timezone.utc))
        self.assertEqual(Z.next_open("2026-07-02").date().isoformat(), "2026-07-06")      # Independence Day kept on the Friday
        self.assertEqual(Z.until("2026-12-24", "day"), "2026-12-28")

    def test_a_change_needs_forty_live_days(self):
        st = {"trials": {"vix_day": ["half as sure"]}, "adopted": {}, "switches": []}
        r = np.random.default_rng(1)
        rows = {}
        for i in range(60):
            y = int(r.random() < .5)
            rows[i] = row(.9 if r.random() < .5 else .1, .5, y, as_of=Q.ds(20000 + i), tr={"half as sure": .5 + (y - .5) * .4})
        Z.adopt(st, dict(list(rows.items())[:30]), "2026-01-05")
        self.assertEqual(st["adopted"], {})
        Z.adopt(st, rows, "2026-01-05")
        self.assertEqual(st["adopted"], {"vix_day": "half as sure"})

    def test_the_checked_ones_newest_day_first_and_no_call_is_said(self):
        a, b, c = row(.54, .55, 0, as_of="2026-12-24"), row(.62, .47, 1, as_of="2026-12-28"), row(.62, .47, 0, as_of="2026-12-28")
        a.update(id="up_SPY_day", to="2026-12-28"), b.update(id="vix_day", to="2026-12-29"), c.update(id="hy_day", to="2026-12-29")
        z = Z.checked({1: a, 2: b, 3: c}, {"up_SPY_day": ("The S&P 500 higher", "%"), "hy_day": ("The high yield spread wider", ""), "vix_day": ("The VIX higher", "points")})
        self.assertEqual([(r["id"], r["call"]) for r in z], [("hy_day", False), ("vix_day", True), ("up_SPY_day", None)])

    def test_better_is_said_only_on_enough_live_days(self):
        rows = {i: row(.6, .5, 1, first=.5, as_of=Q.ds(20000 + i)) for i in range(10)}
        self.assertEqual(Z.against_first(rows)["answer"], "too early")
        r = np.random.default_rng(2)
        rows = {i: row(.5 + .3 * (y - .5) + r.normal(0, .02), .5, y, first=.5, as_of=Q.ds(20000 + i)) for i in range(60) for y in [int(r.random() < .5)]}
        self.assertEqual(Z.against_first(rows)["answer"], "better")


class Health(unittest.TestCase):
    def test_a_missing_input_is_replaced_by_its_last_copy(self):
        P, d, *_ = world(n=800)
        f = Fake()
        with f.on():
            HL.keep(P["ser"], P["px"])
            ser = {k: v for k, v in P["ser"].items() if k != "fred:VIXCLS"}
            notes = []
            got = HL.mend(ser, dict(P["px"]), notes)
            self.assertEqual([g["id"] for g in got], ["fred:VIXCLS"])
            self.assertEqual(len(ser["fred:VIXCLS"].t), len(P["ser"]["fred:VIXCLS"].t))
            late = {k: v for k, v in ser.items() if k != "fred:VIXCLS"}
            for s in late.values():
                s.t = s.t + 90
            self.assertEqual(HL.mend(late, dict(P["px"]), []), [])          # too old to stand in

    def test_only_what_is_still_missing_after_everything_was_asked_is_repaired(self):
        import targets as T
        P, d, *_ = world(n=800)
        w = {"web:x": Q.Series("web:x", "web", "News", "", [(Q.ds(int(t)), 1.0 + i % 7) for i, t in enumerate(d)])}
        f = Fake()
        gone = {k: v for k, v in P["ser"].items() if k != "fred:DGS10"}
        with f.on(), mock.patch.object(T.sources, "load", lambda log: (dict(gone), dict(P["px"]), [])), mock.patch.object(T.web, "load", lambda *a: (dict(w), [], None)), mock.patch.object(T.F, "layout", lambda s, d: (None, [])):
            HL.keep(dict(P["ser"], **w), P["px"])
            self.assertEqual([m["id"] for m in T.gather(newest=True, log=lambda *a: None)["mended"]], ["fred:DGS10"])

    def test_late_wild_and_bad(self):
        s = Q.Series("fred:X", "rates", "A yield", "", [(Q.ds(20000 + i), i) for i in range(60)])
        late, ended = HL.late({"fred:X": s}, Q.ds(20100))
        self.assertEqual((late[0]["name"], late[0]["days"], ended), ("A yield", 41, 0))
        self.assertEqual(HL.late({"fred:X": s}, Q.ds(20500))[1], 1)
        self.assertEqual(HL.wild([{"id": "a", "odds": .999}, {"id": "b", "odds": .5}, {"id": "c", "odds": .9}], [{"id": "c", "odds": .2}]), ["a", "c"])
        r = np.random.default_rng(0)
        self.assertEqual(HL.bad({"a": [(.35 + r.normal(0, .05), .25) for _ in range(60)], "b": [(.25 + r.normal(0, .05), .25) for _ in range(60)], "c": [(.9, .25)] * 10}), ["a"])

    def test_the_list_of_runs(self):
        now = 1000000.0
        b = [{"t": now - 90000, "at": "a", "ok": None}, {"t": now - 50000, "at": "b", "ok": True, "tries": 2}, {"t": now - 100, "at": "c", "ok": None}]
        r = HL.runs(b, now)
        self.assertEqual((r["failed"], r["again"], r["recovered"], r["broken"]), (1, 1, 1, []))
        b.append({"t": now - 50, "at": "d", "ok": False, "why": "claims"})
        self.assertEqual(HL.runs(b, now)["broken"], [{"at": "d", "what": "claims"}])


class Plain(unittest.TestCase):
    def test_every_reviewed_rule_can_be_said(self):
        import plain
        self.assertEqual([r["expr"] for r in B.RL.RULES2 if not plain.say(r)], [])
        say = lambda e, t="rec12", d=1: plain.say({"expr": e, "target": t, "dir": d})  # noqa: E731
        self.assertEqual(say("t10y3m < 0"), "The 10-year minus 3-month curve below 0%: a recession within 12 months more likely")
        self.assertEqual(say("from_hi(spx,12) < -20", "spx_12m"), "The S&P 500 more than 20% below its high of a year: the S&P 500 higher over the next 12 months")
        self.assertEqual(say("unrate - lo(unrate,12) >= 0.5", "spx_dd6", -1), "Unemployment 0.5 points above its low of a year: a deeper S&P 500 fall within 6 months")
        self.assertEqual(say("((t10y3m < 0) + (yoy(copper) < 0)) >= 2", "gold_6m", -1), "At least 2 of these 2 signs: the 10-year minus 3-month curve below 0%; copper down on a year: gold lower over the next 6 months")


class Checked(unittest.TestCase):
    """only what held up may reach the lessons, and nothing from a video before its numbers were checked."""

    def run_it(self, notes, f=None, why=""):
        f = f or Fake()
        vix = [(Q.dn("2019-01-01") + i, 20.0 + (60 if i == 440 else 0)) for i in range(900)]
        with f.on(), mock.patch.object(B, "raw_notes", lambda since=0: (notes, why)), mock.patch.object(N, "read_web", lambda *a, **k: ([], [])), mock.patch.object(N, "raw", lambda k: vix if k == "vix" else []), \
                mock.patch.object(N, "test_rules", lambda rs: ({B.fingerprint(r): {"verdict": "held" if r["expr"] == "a" else "failed", "p": .0001, "events": 9} for r in rs}, {}, {})), \
                mock.patch.object(N, "older", lambda *a: None), mock.patch.object(B.RL, "RULES2", [{"expr": "a", "target": "spx_6m", "dir": 1, "idea": "one"}, {"expr": "b", "target": "spx_6m", "dir": 1, "idea": "two"}]):
            doc = Z.read_and_check("2021-05-01", [], {}, False)
        return doc, f.d[N.KEPT]

    def test_only_held_rules_are_handed_on(self):
        doc, led = self.run_it([])
        self.assertEqual([r["expr"] for r in led["held_rules"]], ["a"])
        self.assertEqual(doc["total"]["rule"], {"held": 1, "failed": 1, "open": 0})

    def test_an_unchecked_video_waits_and_doubt_is_cut_out(self):
        v = {"id": "yt-abc-1", "kind": "video", "video": "abc", "created": 1616000000000, "text": "The VIX closed at 80 on March 16, 2020. The VIX closed at 55 on March 20, 2020."}
        doc, led = self.run_it([v])
        self.assertEqual((doc["today_read"]["videos_wait"], [k for k in led["claims"] if k.startswith("fact")]), (1, []))
        doc, led = self.run_it([dict(v, doubt=["The VIX closed at 55 on March 20, 2020."])])
        facts = [c for k, c in led["claims"].items() if k.startswith("fact")]
        self.assertEqual([c["status"] for c in facts], ["held"])
        self.assertNotIn("abc", str(doc))                                   # no video is named on the page

    def test_a_number_not_held_against_the_sound_is_not_called_false(self):
        v = {"id": "yt-abc-1", "kind": "video", "video": "abc", "created": 1616000000000, "doubt": [], "text": "The VIX closed at 55 on March 16, 2020."}
        for sure, want in ((False, "open"), (True, "failed")):
            _, led = self.run_it([dict(v, compared=sure)])
            self.assertEqual([(c["status"], c["src"][0]["v"]) for k, c in led["claims"].items() if k.startswith("fact")], [(want, "abc")])

    def test_a_video_taken_out_is_forgotten_but_not_when_the_store_was_silent(self):
        v, f = {"id": "yt-abc-1", "kind": "video", "video": "abc", "created": 1616000000000, "doubt": [], "text": "The VIX closed at 80 on March 16, 2020."}, Fake()
        facts = lambda led: [k for k in led["claims"] if k.startswith("fact")]  # noqa: E731
        self.assertEqual(len(facts(self.run_it([v], f)[1])), 1)
        self.assertEqual(len(facts(self.run_it([], f, "not all of his videos")[1])), 1)
        self.assertEqual(facts(self.run_it([], f)[1]), [])
        self.assertEqual(f.d[N.VIDEOS], {})

    def test_no_word_of_a_note_is_published(self):
        doc, _ = self.run_it([{"id": "n", "created": 1616000000000, "text": "My secret plan is zebra. The VIX closed at 80 on March 16, 2020, zebra."}])
        self.assertNotIn("zebra", str(doc))
        self.assertEqual(doc["total"]["fact"]["held"], 1)


if __name__ == "__main__":
    unittest.main()
