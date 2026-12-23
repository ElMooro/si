"""split_heal: real breaks of data/_ma200/closes.json on 2026-12-23, and moves that must stay as they are."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import split_heal as sh

DOC = {"since": "2026-08-29", "banked_at": "2026-12-22", "splits": [
    {"ticker": "SITM", "execution_date": "2026-12-07", "split_from": 1.0, "split_to": 3.0},
    {"ticker": "SOXX", "execution_date": "2026-11-05", "split_from": 1.0, "split_to": 3.0},
    {"ticker": "ETHA", "execution_date": "2026-10-06", "split_from": 3.0, "split_to": 1.0}]}
REC = sh.recorded_splits(DOC)
QUIET = {"log": lambda *a: None}


def days(month, n=8, year=2026):
    return ["%d-%02d-%02d" % (year, month, d + 1) for d in range(n)]


def test_a_forward_split_is_adjusted_once():
    said, c = [], [450.0, None, 452.0, 453.65, 155.0, 156.0, 154.0, 157.0]
    ev = sh.heal_closes("SOXX", days(11), c, recorded=REC, log=said.append)
    assert [(e["date"], e["factor"], e["recorded"]) for e in ev] == [("2026-11-05", 0.333333, True)]
    assert c == [150.0, None, 150.6667, 151.2167, 155.0, 156.0, 154.0, 157.0] and "a split of x0.3333" in said[0]
    assert sh.heal_closes("SOXX", days(11), c, recorded=REC, **QUIET) == []


def test_a_reverse_split_and_a_two_session_glitch():
    c = [20.0, 20.4, 20.37, 60.33, 61.0, 60.0, 62.0, 61.0]
    assert sh.heal_closes("ETHA", days(10), c, recorded=REC, **QUIET)[0]["factor"] == 3.0 and abs(c[0] - 60) < 1e-6
    c = [227.0, 227.42, 462.48, 464.42, 227.8, 228.0, 229.0, 230.0]                         # HON, June 2026: outside the recorded list
    assert len(sh.heal_closes("HON", days(6), c, recorded=REC, **QUIET)) == 2 and c[:4] == [227.0, 227.42, 231.24, 232.21]


def test_the_recorded_split_explains_a_wider_ratio():
    c = [420.0, 424.31, 130.09, 131.0]
    assert sh.heal_closes("SITM", ["2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08"], c, recorded=REC, **QUIET)[0]["factor"] == 0.333333
    c = [420.0, 424.31, 130.09, 131.0]
    assert sh.heal_closes("SITM", ["2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08"], c, **QUIET) == [] and c[0] == 420.0


def test_a_stored_file_joined_to_newer_closes_breaks_before_the_split_day():
    c = [450.0, 453.0, 151.5, 152.0]                          # stored before the split; the join stands four weeks ahead of it
    assert [(e["date"], e["factor"]) for e in sh.heal_closes("SOXX", days(10, 4), c, recorded=REC, **QUIET)] == [("2026-10-03", 0.333333)]
    assert c == [150.0, 151.0, 151.5, 152.0]
    # the split came first: a later move of the same size is no split
    assert sh.heal_closes("ETHA", days(12, 4), [60.0, 60.0, 181.0, 182.0], recorded=REC, **QUIET) == []


def test_a_crash_stays_a_crash():
    said = []
    for month, close, volumes, rec, why in (
            (9, 25.0, None, REC, "no split recorded"),                                       # exactly half, but the calendar covers the day
            (3, 22.5, None, None, "not a common split ratio"),
            (3, 25.0, [10, 11, 9, 10, 140, 120, 90, 80], None, "volume says a real move")):
        c = [50.0, 51.0, 50.0, 50.0, close, close, close, close]
        assert sh.heal_closes("XYZ", days(month), c, volumes and list(volumes), rec, said.append) == [] and c[0] == 50.0, why
        assert why in said[-1], said[-1]


def test_ordinary_moves_and_reused_tickers_are_ignored():
    c = [10.0, 7.0, 11.5, 11.0]
    assert sh.heal_closes("A", days(3, 4), c, **QUIET) == []
    c = [10.0] + [None] * 6 + [100.0]
    assert sh.heal_closes("BNY", days(3), c, **QUIET) == [] and c[0] == 10.0
    assert sh.recorded_splits({}) is None and sh.recorded_splits(None) is None


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)
