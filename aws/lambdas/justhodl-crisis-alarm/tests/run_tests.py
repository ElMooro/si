"""The crisis alarm's rules on made-up figures: what starts each level, what never does, and what ends it."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import ca_build as B  # noqa: E402
import ca_core as C  # noqa: E402

D = C.DN


def weekdays(a, b):
    return [d for d in range(D(a), D(b) + 1) if C.weekday(d) < 5]


def rates(a, b, jumps):
    days = weekdays(a, b)
    return {d: 4.10 + jumps.get(C.ISO(d), 0) for d in days}, {d: 4.25 for d in range(D(a), D(b) + 1)}, {d: 4.00 for d in range(D(a), D(b) + 1)}


def test_calendar_days():
    days = weekdays("2026-08-03", "2027-01-04")
    cal = {C.ISO(d): x for d, x in zip(days, C.ordinary(days))}
    assert cal["2026-08-31"] == cal["2026-10-30"] == cal["2026-11-02"] == "month end" and cal["2026-09-15"] == cal["2026-11-16"] == "settlement day"
    assert [cal[x] for x in ("2026-09-29", "2026-09-30", "2026-10-01", "2026-10-02", "2026-10-05")] == ["quarter end"] * 5 and cal["2026-10-06"] is None and cal["2026-09-28"] is None
    assert cal["2026-12-30"] == cal["2026-12-31"] == cal["2027-01-01"] == "year end" and cal["2026-12-29"] is None
    assert [x for x in C.ordinary(weekdays("2026-11-02", "2026-12-29"))][-1] is None, "the newest day is judged by the calendar, not by where the data ends"


def test_a_spike_is_an_ordinary_day_that_stands_out():
    line = C.repo_line(*rates("2026-05-04", "2026-12-31", {"2026-09-30": .5, "2026-10-15": .6, "2026-11-10": .31, "2026-11-11": .2, "2026-11-12": .02, "2026-12-08": .14}))
    assert [(s["from"], s["to"], s["most"]) for s in C.spikes(line)] == [("2026-11-10", "2026-11-12", 31.0)]
    at = {C.ISO(x["d"]): x for x in line}
    assert at["2026-09-30"]["cal"] == "quarter end" and at["2026-09-30"]["jump"] == 50.0 and not at["2026-09-30"]["on"] and not at["2026-12-08"]["on"]


def test_a_cut_by_the_fed_is_no_spike():
    rate, top, low = rates("2026-05-04", "2026-12-31", {})
    cut = D("2026-11-10")
    top, low = {d: v - (.5 if d >= cut else 0) for d, v in top.items()}, {d: v - (.5 if d >= cut else 0) for d, v in low.items()}
    rate = {d: v - (.5 if d > cut else 0) for d, v in rate.items()}
    assert C.spikes(C.repo_line(rate, top, low)) == []


def test_levels_and_how_red_ends():
    days = weekdays("2026-05-04", "2026-12-31")
    repo = C.repo_line(*rates("2026-05-04", "2026-12-31", {"2026-09-09": .4, "2026-10-20": .4}))
    dollar, ccc = [["2026-08-07", "r", 1], ["2026-12-04", "f", 1]], [["2026-09-18", "r", 1], ["2026-11-13", "f", 1]]
    s = [(C.ISO(a), v) for a, _, v in C.spells(C.path(dollar, ccc, repo, days))]
    assert s == [("2026-05-04", 0), ("2026-08-10", 1), ("2026-09-21", 2), ("2026-10-21", 3), ("2026-11-16", 1), ("2026-12-07", 0)], s


def test_no_red_for_want_of_data():
    day, old = "2026-12-31", {"s": "r", "since": "2026-08-07", "w": "2026-11-20", "v": 1, "v4": 0}
    new = {**old, "w": "2026-12-25"}
    line = C.repo_line(*rates("2026-05-04", "2026-12-11", {"2026-12-11": .4}))
    lv = lambda d, c, was: B.decide(B.reading_rows(day, d, c, {"s": None}, line, None, {}), was)  # noqa: E731
    assert lv(new, new, 2) == 2 and lv(new, old, 2) == 1 and lv(old, new, 2) is None and lv(new, new, 3) == 3
    h = B.head(day, "x", None, day, B.reading_rows(day, old, new, {"s": None}, line, None, {}))
    assert h["buys_open"] is False and h["go_to_cash"] is False and len(h["notices"]) == 2


def test_words_are_plain():
    for t in B.SAY + B.ENDS + [B.CASH]:
        assert "--" not in t and "—" not in t
    assert "Go all in cash now" in B.SAY[3] and "No stock or ETF buys" in B.SAY[1] and "Nothing is sold" in B.CASH


if __name__ == "__main__":
    for n, f in list(globals().items()):
        if n.startswith("test_"):
            f()
            print("ok", n)
