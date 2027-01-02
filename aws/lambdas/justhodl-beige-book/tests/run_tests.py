"""tests for bb_build (pure)"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import bb_build as B  # noqa: E402

PAGE = ("<html><nav><p>Search the site and find what you want here quickly</p></nav><main><div class=\"i9-c-rich-text-area\"><h1>New York: January 1985</h1>"
        "<p>Economic activity in the district <b>grew</b> at a solid pace, and retail sales increased strongly during the holidays.</p>"
        "<p>Short.</p><p>Manufacturers reported that orders declined and hiring slowed; some firms announced layoffs &amp; cutbacks.</p></div>"
        "<div class=\"i9-c-footer__content\"><p>Copyright notice for the whole site that should never be read as report text at all.</p></div></main></html>")


def t_page_text():
    t = B.page_text(PAGE)
    assert t.startswith("Economic activity") and "Short." not in t and "Copyright" not in t and "Search the site" not in t and "layoffs & cutbacks" in t, t


def t_page_without_paragraphs():
    raw = ("<div class=\"i9-c-rich-text-area\"><h1>Boston: March 1996</h1><pre>Business activity in the First District grew modestly in\nJanuary and February, and retailers reported that sales increased.\n\n"
           "Manufacturers said orders were flat to slightly lower and several\nfirms reported layoffs at their plants in the region.</pre></div><div class=\"i9-c-footer\">x</div>")
    t = B.page_text(raw)
    assert t.startswith("Business activity in the First District grew modestly in January") and "layoffs" in t and len(t.split("\n")) == 2, t


def t_score():
    s = B.score(B.page_text(PAGE))
    # growth: grew, solid, increased, strongly (4); weakness: declined, slowed, layoffs, cutbacks (4)
    assert s["pos"] == 4 and s["neg"] == 4 and s["tone"] == 0.0, s
    assert s["topics"]["consumer"] > 0 and s["topics"]["manufacturing"] < 0 and s["topics"]["labor"] < 0, s["topics"]
    assert B.score("") is None and B.net(1, 1) is None


def t_national_and_ranks():
    good = "Activity grew and sales increased strongly; hiring improved and demand was robust and solid."
    bad = "Activity declined and sales fell; hiring slowed, layoffs rose and demand was weak and soft with a recession feared."
    reps = []
    for i, m in enumerate(["%d-%02d" % (y, mo) for y in range(1990, 1996) for mo in (1, 3, 5, 7, 9, 11)]):
        txt = bad if i % 5 == 4 else good
        texts = {c: txt for c in B.CODES}
        texts["su"] = txt
        reps.append(B.national(m, texts))
    assert reps[0]["n"] == 12 and reps[0]["tone"] > 50 and reps[4]["tone"] < 0 and reps[4]["recession"] == 13
    assert B.national("1990-01", {"bo": good}) is None
    rk = B.with_ranks(reps)
    assert rk[0]["pct"] is None and rk[14]["pct"] == 0.0 and rk[15]["pct"] is not None
    assert rk[6]["chg_1y"] == 0.0     # a year earlier read the same
    rows = B.district_table(rk)
    assert rows[0][1] == "Boston" and rows[0][2] == rk[-1]["d"]["bo"] and len(rows) == 12


def t_test_rule():
    reps, rec, closes = [], {}, {}
    months = ["%d-%02d" % (y, mo) for y in range(1975, 2021) for mo in (1, 4, 7, 10)]
    for i, m in enumerate(months):
        weak = i % 10 == 9
        reps.append({"m": m, "tone": -30.0 if weak else 30.0 + (i % 7), "d": {}, "topics": {}})
        if weak:
            rec[B.shift(m, 3)] = 1
    for y in range(1975, 2022):
        for mo in range(1, 13):
            mm = "%d-%02d" % (y, mo)
            rec.setdefault(mm, 0)
            closes[mm] = 100.0 * (1.005 ** ((y - 1975) * 12 + mo))
    t = B.test(B.with_ranks(reps), closes, rec)
    assert t["early"]["recession_after_low"] > t["early"]["recession_after_other"] + 15, t["early"]
    assert t["late"]["low_reports"] > 0 and t["warns_of_recession"] is True, t
    assert abs(B.forward_return(closes, "2000-01", 6) - 100 * (1.005 ** 6 - 1)) < 1e-6
    assert B.recession_within({"2000-01": 1}, "2000-01", 12) is None


def t_read_line():
    doc = {"latest": {"m": "2026-11", "label": "November 2026", "tone": 12.3, "pct": 18.0, "chg_1y": -9.4},
           "test": {"late": {"recession_after_low": 38, "recession_after_other": 6}}}
    s = B.read_line(doc)
    assert "November 2026 Beige Book reads weak" in s and "+12.3" in s and "warmer than 18%" in s and "-9.4 on a year" in s and "38%" in s, s


TESTS = [t_page_text, t_page_without_paragraphs, t_score, t_national_and_ranks, t_test_rule, t_read_line]
if __name__ == "__main__":
    for t in TESTS:
        t()
    print("ok %d tests" % len(TESTS))
