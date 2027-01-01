"""What's hot: names in headlines, the lists, the usual week. No network, no bucket."""
import io
import os
import sys
import zipfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import wh_build as B  # noqa: E402
import wh_names as N  # noqa: E402
import wh_press as P  # noqa: E402

NAMES = {"NVDA": "NVIDIA Corporation", "AAPL": "Apple Inc.", "GOOGL": "Alphabet Inc.", "GOOG": "Alphabet Inc.", "TGT": "Target Corporation", "TOP": "TOP Financial Group Limited", "GS": "The Goldman Sachs Group, Inc.", "NET": "Cloudflare, Inc.", "GAP": "The Gap, Inc.", "SNAP": "Snap Inc.",
         "JBL": "Jabil Inc.", "QUBT": "Quantum Computing, Inc.", "MTX": "Minerals Technologies Inc.", "ALL": "The Allstate Corporation", "META": "Meta Platforms, Inc."}
FUNDS = {"SPY": "SPDR S&P 500 ETF Trust", "ARKK": "ARK Innovation ETF", "BUG": "Global X Cybersecurity ETF", "TOPT": "iShares Top 20 U.S. Stocks ETF"}


def test_company_by_name_ticker_and_what_it_is_also_called():
    f = N.Finder(NAMES).find
    assert f("Nvidia and Apple slip as chip stocks fall") == ["NVDA", "AAPL"]
    assert f("YouTube raises its prices again") == ["GOOGL"] and f("Jabil (NYSE: JBL) lifts its outlook") == ["JBL"]
    assert f("Alphabet (GOOG) hits a record") == ["GOOGL"], "both share classes are one company"


def test_everyday_words_count_only_beside_a_stock_word():
    f = N.Finder(NAMES).find
    assert f("Ukraine says the target was a bridge") == [] and f("Target stock falls after earnings") == ["TGT"]
    assert f("Mind the Gap in your pension") == [] and f("SNAP benefits delayed in four states") == []
    assert f("3 Top Stocks to Buy Now") == [] and f("The Best Quantum Computing Stock to Buy") == [] and f("Critical Minerals shares jump") == []


def test_a_bank_heard_as_an_analyst_is_not_the_subject():
    f = N.Finder(NAMES).find
    assert f("Goldman Sachs sees gold at $6,000") == [] and f("Goldman Sachs upgrades Nvidia to buy") == ["NVDA"]
    assert f("Goldman Sachs to cut 900 jobs in London") == ["GS"]


def test_the_same_word_for_somebody_else():
    f = N.Finder({"INTC": "Intel Corp.", "ORCL": "Oracle Corporation", "AMZN": "Amazon.com, Inc."}).find
    assert f("Warning sign, says former Canadian intel chief") == [] and f("Says Former Canadian Intel Chief") == [] and f("Intel chief executive quits") == ["INTC"] and f("Intel cuts prices") == ["INTC"]
    assert f("Amazon Basin burns again") == [] and f("The Oracle of Omaha retires") == []


def test_funds_by_ticker_or_full_name():
    f = N.Funds(FUNDS).find
    assert f("Why the Global X Cybersecurity ETF jumped today") == ["BUG"] and f("It's almost never too late to buy SPY") == ["SPY"]
    assert f("A bug in the code took the site down") == [] and f("BUG beats other ETFs this month") == ["BUG"]


def test_themes_read_the_headline_and_every_pattern_is_named():
    t = N.themes_of
    assert "ai" in t("OpenAI raises money for AI chips") and "semis" in t("OpenAI raises money for AI chips")
    assert t("He said the airport was quiet") == [] and "solar" not in t("A solar eclipse crosses Spain") and "sp500" in t("S&P 500 ends the year higher")
    assert "silver" not in t("She won a silver medal") and len(N.THEMES) == 47


def test_notices_and_repeats_are_dropped():
    rows = [["fool.com", "Nvidia Stock Is Soaring Today &amp; Here Is Why", "https://a/1"], ["aol.com", "Nvidia stock is soaring today & here is why", "https://b/2"], ["prnewswire.com", "INVESTOR ALERT: Pomerantz Law Firm reminds Nvidia investors", "https://c/3"], ["cnbc.com", "Short", ""]]
    d = P.one_day([rows, None])
    assert [r[0] for r in d] == ["fool.com"] and "&amp;" not in d[0][1]
    c = P.count(d, N.Finder(NAMES), N.Funds(FUNDS))
    assert c["x"]["s:NVDA"][0][3] == 1 and c["n"] == 1 and c["s"] == {"NVDA": 1} and c["x"]["s:NVDA"][0][0] == "fool.com"


def test_a_file_gives_only_the_sites_we_count():
    def line(site, title):
        return "\t".join(["id", "20261230000000", "1", site, "https://%s/x" % site, "x", "<PAGE_TITLE>%s</PAGE_TITLE>" % title])
    raw = io.BytesIO()
    with zipfile.ZipFile(raw, "w") as z:
        z.writestr("a.gkg.csv", "\n".join([line("cnbc.com", "Apple falls"), line("localpaper.example", "Apple pie contest"), "broken"]))
    assert P.read_file(raw.getvalue()) == [["cnbc.com", "Apple falls", "https://cnbc.com/x"]]
    assert len(P.stamps("2026-12-30")) == 96 and P.stamps("2026-12-30")[-1] == "20261230234500"


def _week(n, m):
    return [{"n": n, "m": dict(m)} for _ in range(7)]


def test_usual_week_is_a_share_of_the_talk():
    days = []
    for _ in range(8):
        days += _week(100, {"A": 10, "B": 2})
    days += _week(50, {"A": 5, "B": 4, "C": 3})                           # a holiday week: half the talk
    s = B.week_sums(days, lambda d: d["m"], lambda d: d["n"])
    rows = B.mention_rows(["A", "B", "C"], str, [("news", s[0], s[1])])
    by = {r["k"]: r for r in rows}
    assert by["A"]["n"] == 35 and by["A"]["usual"] == 35.0 and by["A"]["x"] == 1.0, by["A"]
    assert by["B"]["x"] == 4.0 and by["C"]["new"] and by["C"]["x"] is None and by["A"]["wk"] == [35] * 9
    assert [r["k"] for r in rows] == ["A", "B", "C"] and [r["k"] for r in B.jumping(rows)] == ["C", "B"]


def test_missing_days_do_not_read_as_silence():
    days = [None] * 28 + _week(100, {"A": 10}) * 4 + _week(100, {"A": 10})
    s = B.week_sums(days, lambda d: d["m"], lambda d: d["n"])
    r = B.mention_rows(["A"], str, [("news", s[0], s[1])])[0]
    assert r["x"] == 1.0 and s[2] == [0, 0, 0, 0, 7, 7, 7, 7, 7]
    lone = B.week_sums([None] * 56 + _week(10, {"A": 1}), lambda d: d["m"], lambda d: d["n"])
    r = B.mention_rows(["A"], str, [("news", lone[0], lone[1])])[0]
    assert r["usual"] is None and r["x"] is None and not r["new"], "with no past nothing is called new"


def _fund(t, **k):
    f = {"t": t, "name": t + " Fund", "lev": 0, "inv": 0, "aum": 1e9, "adv": 5e6, "m6": 1.0, "d1": 0, "w1": 0, "m1": 0, "m3": 0, "y1": 0, "cls": "Equity", "focus": "Large Cap"}
    f.update(k)
    return f


def test_the_week_is_five_sessions_on_todays_share_count():
    rows = [("2026-12-%02d" % d, c) for d, c in ((22, 9.0), (23, 100.0), (24, 102.0), (28, 101.0), (29, 51.0), (30, 52.0), (31, 55.0))]
    assert B.week_change(rows, [("2026-12-29", 0.5)]) == 10.0 and B.week_change(rows[:5]) is None and B.week_change(rows, [("2026-12-23", 0.5)]) == -45.0


def test_hottest_funds_same_parts_as_theme_heat():
    fs = [_fund("A", m6=30.0), _fund("B", m6=10.0), _fund("C", m6=-5.0), _fund("L", lev=1, m6=99.0), _fund("S", aum=2e8), _fund("Y", name="YieldMax NVDA Option Income", m6=50.0), _fund("T", cls="Fixed Income", name="0-3 Month Treasury Bill")]
    field = B.fund_field(fs)
    assert [f["t"] for f in field] == ["A", "B", "C"]
    uni = {t: {"current": True, "aum": 1e9, "w5": 1e7, "w20": v, "w60": v} for t, v in (("A", 2e8), ("B", 1e8), ("C", -1e8))}
    usd = {t: [1e6] * 252 + [m * 1e6] * 21 for t, m in (("A", 3), ("B", 2), ("C", 1))}
    W = {"momentum": .5, "attention": 1 / 6, "inflows": 1 / 3}
    rows, n = B.funds_hot(field, uni, usd, W)
    assert [r["t"] for r in rows] == ["A", "B", "C"] and rows[0]["heat"] == 100.0 and rows[1]["heat"] == 50.0 and rows[2]["heat"] == 0.0 and n == 3
    uni["B"]["current"] = False
    assert [r["t"] for r in B.funds_hot(field, uni, usd, W)[0]] == ["A", "C"], "a fund with a part missing is not ranked on less"


def test_flows_leave_out_old_figures_and_share_count_jumps():
    base = {"lev": False, "cls": "Equity", "as_of": "2026-12-31", "current": True, "aum": 1e9, "w20": None, "w1": None}
    fs = [dict(base, t="A", name="A", w5=5e7), dict(base, t="B", name="B", w5=-7e7), dict(base, t="M", name="M", w5=8e8, src="copy"), dict(base, t="I", name="I", w5=-6e8, src="issuer"), dict(base, t="V", name="V", w5=9e8, current=False, aum=1e12)]
    out, left = B.fund_flows(fs, {"A": {"w1": 1.5}})
    assert [r["t"] for r in out["w"]["in"]] == ["A"] and [r["t"] for r in out["w"]["out"]] == ["I", "B"] and left == ["M"] and out["w"]["in"][0]["chg"] == 1.5 and out["d"] == {"in": [], "out": [], "n": 0}


def test_stock_money_two_ways():
    c = ["name", "d", "w", "m", "q", "y", "cap", "close", "blank", "flow", "press", "retail", "press_share"]
    rows = {"A": ["A", 1, 2, 3, 4, 5, 1e9, 9, None, [1, -5, 1, 1, 1], [1, 50, 1, 1, 1], None, [1, 2, 3, 4, 5]], "B": ["B", 1, 2, 3, 4, 5, 1e9, 9, None, [1, 7, 1, 1, 1], [1, -60, 1, 1, 1], None, [1, 2, 3, 4, 5]], "GOOG": ["G", 1, 2, 3, 4, 5, 1e9, 9, None, None, [1, 99, 1, 1, 1], None, None]}
    w = B.stock_flows({"columns": c, "rows": rows})["w"]
    assert [r["t"] for r in w["in"]] == ["A"] and [r["t"] for r in w["out"]] == ["B"] and [r["t"] for r in w["funds_in"]] == ["B"] and [r["t"] for r in w["funds_out"]] == ["A"]


def test_a_week_bigger_than_its_month_is_a_misread_holding():
    assert B.through([2e6, 2.97e9, 8.1e7, 1, 1], 1) is None and B.through([2e6, 1.4e9, 1.4e9, 1, 1], 1) == 1.4e9 and B.through(None, 1) is None and B.through([1, 2, 3, 4, 5], 2) == 3


def test_reddit_leaves_out_tickers_that_are_words():
    rows = [{"symbol": "NVDA", "mentions": 50}, {"symbol": "IT", "mentions": 9}, {"symbol": "GOOG", "mentions": 3}, {"symbol": "GOOGL", "mentions": 4}] + [{"symbol": "X%d" % i, "mentions": 1} for i in range(60)]
    d = B.reddit_day({"communities": {"all-stocks": {"rows": rows}}})
    assert d["m"]["NVDA"] == 50 and "IT" not in d["m"] and d["m"]["GOOGL"] == 7 and d["n"] == 117
    assert B.reddit_day({"communities": {}}) is None


if __name__ == "__main__":
    k = 0
    for n, f in sorted(globals().items()):
        if n.startswith("test_"):
            f()
            k += 1
    print("%d tests passed" % k)
