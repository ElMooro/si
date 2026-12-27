"""The diary: right day, nothing made up, missed days shown, and speech without full stops still read."""
import json
import unittest
from datetime import datetime, timezone

import ideas as I
import progress as G
import series as Q

U = lambda s: datetime.fromisoformat(s).replace(tzinfo=timezone.utc)  # noqa: E731


def ver(i, what="new", now=.2, was=.2, first=.2, usual=.25, better="lower"):
    return {"id": i, "name": i, "what": what, "now": now, "was": was, "first": first, "usual": usual, "better": better}


def entry(day, **k):
    e = {"day": day, "studied": True, "closed": False, "as_of": day, "runs": [day + "T03:00:00+00:00"], "versions": [ver("a"), ver("b"), ver("c")], "data": {"points": 5, "groups": {"prices": 5}}, "notes": {"total": 10, "new": 2, "found": [], "changed": []}, "web": {"companies": 7}}
    e.update(k)
    return e


class Days(unittest.TestCase):
    def test_a_night_is_one_day(self):
        for t in ("2026-12-29T02:50:00", "2026-12-29T08:10:00", "2026-12-29T12:20:00", "2026-12-29T17:10:00"):
            self.assertEqual(G.learn_day(U(t)), "2026-12-28", t)
        self.assertEqual(G.learn_day(U("2026-12-29T18:30:00")), "2026-12-29")

    def test_nothing_else_in_the_run_is_called_day(self):
        import ast, pathlib
        t = ast.parse((pathlib.Path(__file__).parents[1] / "daily.py").read_text())
        main = next(f for f in t.body if isinstance(f, ast.FunctionDef) and f.name == "main")
        self.assertEqual(sum(isinstance(n, ast.Name) and n.id == "day" and isinstance(n.ctx, ast.Store) for n in ast.walk(main)), 1)

    def test_a_day_without_a_run_is_shown_as_missed(self):
        p = G.public([entry("2026-12-24", first=True), entry("2026-12-27")], "2026-12-28", U("2026-12-29T03:00:00"), {})
        self.assertEqual([d["state"] for d in p["days"]], ["first", "missed", "missed", "nothing", "missed"])
        self.assertEqual((p["totals"]["missed"], p["totals"]["studied"]), (3, 2))

    def test_seeded_days_say_only_what_was_logged(self):
        book = [{"as_of": "2026-12-23", "at": "x", "readings": 1, "learning": [{"id": "a", "what": "first", "exam_new": .2, "exam_old": None, "better": "lower"}]},
                {"as_of": "2026-12-24", "at": "y", "readings": 2, "learning": [{"id": "a", "what": "new", "exam_new": .19, "exam_old": .2, "better": "lower"}]}]
        a, b = G.seed(book, {"a": "A"}, 200)
        self.assertEqual((G.state(a), G.state(b)), ("first", "looked"))
        self.assertEqual((a["versions"][0]["first"], a["versions"][0]["now"]), (.2, .19))
        self.assertNotIn("notes", b)


class Judging(unittest.TestCase):
    def test_a_hair_is_not_learning(self):
        self.assertEqual(G.state(entry("d", versions=[ver("a", now=.1999)])), "nothing")
        self.assertEqual(G.state(entry("d", versions=[ver("a", now=.19)])), "learned")
        self.assertEqual(G.state(entry("d", versions=[ver("a", what="kept", now=.19)])), "nothing")
        self.assertEqual(G.state(entry("d", notes={"found": [{"words": "w", "now": "failed"}]})), "nothing")
        self.assertEqual(G.state(entry("d", notes={"found": [{"words": "w", "now": "held_thin"}]})), "learned")

    def test_score_against_the_first_copy(self):
        s = G.score([ver("a", now=.1, first=.2, usual=.2), ver("b", now=.1, first=.2, usual=.2), ver("c", now=.1, first=.2, usual=.2), ver("stocks", now=.03, first=.02, better="higher")])
        self.assertEqual((s["odds"], s["odds_first"], s["stocks"], s["stocks_first"]), (.5, 0, .03, .02))

    def test_two_runs_of_one_day_add_up(self):
        m = G.merge(entry("d", closed=True), entry("d"))
        self.assertEqual((m["notes"]["new"], m["data"]["points"], m["data"]["groups"]["prices"], len(m["runs"]), m["closed"]), (4, 10, 10, 2, False))
        late = G.merge(entry("d", versions=[ver("z")]), entry("d", closed=True, versions=[ver("y", what="closed")]))
        self.assertEqual(late["versions"][0]["id"], "z")
        self.assertEqual(G.merge(entry("c"), entry("d"))["notes"]["new"], 2)

    def test_new_readings_are_counted_once(self):
        s = Q.Series("x", "prices", "X", "s", [("2026-12-%02d" % d, d) for d in range(1, 25)])
        n, seen = G.fresh_readings({"x": s}, {"x": Q.dn("2026-12-22")})
        self.assertEqual(n, {"prices": 2})
        self.assertEqual(G.fresh_readings({"x": s}, seen)[0], {})
        self.assertEqual(G.fresh_readings({"x": s}, {})[0], {})


class Speech(unittest.TestCase):
    """Invented speech, the way captions write it down."""
    TALK = ("so what i always tell people is when the yield curve inverts you usually get a recession and nobody wants to hear that but it is what it is " * 1 +
            "and look i have been doing this for thirty years and every time the vix goes above 40 that's when stocks rally hard over the next year and people just cannot stomach it so they sell at the bottom " +
            "now if you look at my dog he is great and if the dog barks you get a headache which has nothing to do with markets ")

    def test_speech_without_full_stops(self):
        got = {(r["expr"], r["target"], r["dir"]) for r in I.market_ideas(self.TALK)}
        self.assertEqual(got, {("t10y2y < 0", "rec12", 1), ("vix > 40", "spx_12m", 1)})

    def test_a_cause_and_its_effect_without_a_joining_word(self):
        one = lambda t: [(r["expr"], r["target"], r["dir"]) for r in I.market_ideas(t)]  # noqa: E731
        self.assertEqual(one("when the VIX goes above 40 the S&P 500 is higher twelve months later"), [("vix > 40", "spx_12m", 1)])
        self.assertEqual(one("every time the dollar rises gold falls over the next year"), [("pct(dxy, 6) > 5", "gold_12m", -1)])
        self.assertEqual(one("every time the yield curve inverts we get a recession within a year"), [("t10y2y < 0", "rec12", 1)])
        for t in ("when the dollar rises and gold falls i stay out", "when stocks fall with bonds i sleep badly", "when i look at gold the dollar comes to mind", "when oil rises i drive less than the market"):
            self.assertEqual(one(t), [], t)
        talk = "look folks " * 40 + "and when the dollar rises gold falls over the next year and that is just how it goes my friends " + "so there you have it " * 20
        self.assertEqual(one(talk), [("pct(dxy, 6) > 5", "gold_12m", -1)])

    def test_caption_lines_and_times(self):
        w = self.TALK.split()
        lines = "\n".join("%d:%02d %s" % (i // 60, i % 60, " ".join(w[i:i + 5])) for i in range(0, len(w), 5))
        self.assertEqual({r["expr"] for r in I.market_ideas(lines)}, {"t10y2y < 0", "vix > 40"})

    def test_a_long_talk_speaks_for_few_traits(self):
        t = "momentum matters and momentum again. debt free and buybacks once. " + "nothing here to see at all today. " * 120
        self.assertEqual(I.stock_ideas(t), {("12-month momentum (last month left out)", 1)})

    def test_the_diary_never_holds_words_of_a_note(self):
        src = open(G.__file__).read()
        self.assertNotIn('"text"', src)
        json.dumps(G.public([entry("2026-12-24")], "2026-12-24", U("2026-12-25T03:00:00"), {}))


if __name__ == "__main__":
    unittest.main()
