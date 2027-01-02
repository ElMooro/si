"""Tests for justhodl-etf-assets' readers, on FMP's real documents of 2026-11-30 (ops 7114 / 7115). Run: python run_tests.py"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ea_build as B  # noqa: E402

SCHD = [{"symbol": "SCHD", "name": "Schwab U.S. Dividend Equity ETF", "isin": "US0000000000", "securityCusip": "000000000", "assetClass": "Equity", "etfCompany": "Schwab", "expenseRatio": 0.06,
         "assetsUnderManagement": 124071547788, "avgVolume": 16000000, "inceptionDate": "2011-10-20", "nav": 35.65, "navCurrency": "USD", "holdingsCount": 102, "domicile": "US",
         "description": "The fund ...", "website": "https://example.com", "updatedAt": "2026-11-30T15:20:20.003Z", "sectorsList": [{"industry": "Energy", "exposure": 19.2}]}]


def test_a_figure_is_fine_or_rounded():
    # to the dollar, to the hundred thousand (Capital Group), to the ten million (Fidelity), a month-end "trillion" (Vanguard), four figures (VTI), to the million (ARK)
    assert B.grain(124071547788) < 1e-10 and B.grain(37758700000) < B.FINE
    for rounded in (28430000000, 1000000000000, 689300000000, 6123000000, 8700000000):
        assert B.grain(rounded) > B.FINE, rounded
    assert B.grain(0) is None and B.grain(None) is None


def test_a_document_becomes_a_reading_without_identifiers():
    rd = B.reading(SCHD)
    assert rd["aum"] == 124071547788.0 and rd["nav"] == 35.65 and rd["fine"] and rd["updated"] == "2026-11-30T15:20:20"
    assert rd["info"] == {"issuer": "Schwab", "asset_class": "Equity", "expense_ratio": 0.06, "inception": "2011-10-20", "holdings": 102, "domicile": "US",
                          "name": "Schwab U.S. Dividend Equity ETF", "nav_currency": "USD"}
    assert "US0000000000" not in json.dumps(rd) and "000000000" not in json.dumps(rd["info"])          # only the named fields are read
    voo = B.reading([{"etfCompany": "Vanguard", "assetsUnderManagement": 1000000000000, "nav": 669.31, "updatedAt": "2026-11-30T10:38:30.045Z"}])
    assert voo["fine"] is False and voo["info"] == {"issuer": "Vanguard"}
    assert B.reading([]) is None and B.reading({"Error Message": "no"}) is None and B.reading(None) is None
    bare = B.reading([{"etfCompany": "Someone", "assetsUnderManagement": None, "nav": 10.0}])
    assert bare["aum"] is None and bare["fine"] is False                                                # described, never a row


def test_the_exchange_calendar():
    assert sorted(B.holidays(2026)) == ["2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25"]
    assert "2027-03-26" in B.holidays(2027) and "2027-06-18" in B.holidays(2027) and "2027-07-05" in B.holidays(2027) and "2027-12-24" in B.holidays(2027)
    assert "2021-12-31" not in B.holidays(2021) and "2022-01-01" not in B.holidays(2022)               # New Year's Day on a Saturday closes nothing
    assert B.session_before("2026-11-27") == "2026-11-25" and B.session_before("2026-11-30") == "2026-11-27" and B.session_after("2026-11-25") == "2026-11-27"
    # a closing by decree is told by a large fund's own ledger, where that ledger covers the day
    days = ["2025-01-0%d" % d for d in (2, 3, 6, 7, 8)] + ["2025-01-10"]
    assert B.session_before("2025-01-10", days) == "2025-01-08" and B.session_before("2025-01-10") == "2025-01-09"
    assert B.session_before("2025-01-14", days) == "2025-01-13"                                         # beyond what the ledger knows, the rule
    rows = [["2026-11-%02d" % d, 1, 1, 1] for d in (27, 25, 24, 23)] + [["2026-06-01", 1, 1, 1]]
    assert B.sessions_of(rows) == []                                                                    # a short ledger is no calendar
    long_ = []
    d = "2026-11-27"
    while len(long_) < 70:
        long_.append([d, 1, 1, 1])
        d = B.session_before(d)
    assert len(B.sessions_of(long_ + [["2025-01-02", 1, 1, 1]])) == 70                                  # taken back to its first hole, no further


def test_a_reading_is_dated_and_kept_only_when_the_figure_changes():
    led = {}
    rd = lambda aum, nav, when: {"aum": aum, "nav": nav, "updated": when, "grain": B.grain(aum), "fine": B.grain(aum) <= B.FINE}      # noqa: E731
    # Monday's run: FMP read the page on Monday morning - Friday's figure
    assert B.take(led, "SCHD", rd(124071547788, 35.65, "2026-11-30T10:20:20"), [], "2026-11-30") == "added"
    assert led["SCHD"]["rows"][0][0] == "2026-11-27" and abs(led["SCHD"]["rows"][0][2] - 124071547788 / 35.65) < 0.01 and led["SCHD"]["rows"][0][3] == 124071547788.0
    # the same figure, read again by FMP on Tuesday: nothing
    assert B.take(led, "SCHD", rd(124071547788, 35.65, "2026-12-01T03:00:00"), [], "2026-12-01") == "same" and len(led["SCHD"]["rows"]) == 1
    # the same net assets beside a NEW NAV: an old figure next to a fresh price (an issuer that posts assets once a month) - never a row
    assert B.take(led, "SCHD", rd(124071547788, 35.91, "2026-12-01T09:00:00"), [], "2026-12-01") == "same" and led["SCHD"]["rows"][0][1] == 35.65
    # Tuesday's run after FMP read Monday's figure on Tuesday morning
    assert B.take(led, "SCHD", rd(124500000123, 35.80, "2026-12-01T10:20:00"), [], "2026-12-01") == "added" and led["SCHD"]["rows"][0][0] == "2026-11-30"
    # Wednesday's run; FMP had read Tuesday's figure on Tuesday EVENING (the issuer posts at night): by the clock it would be Monday's - it is the next session's
    assert B.take(led, "SCHD", rd(124900000456, 35.90, "2026-12-01T23:40:00"), [], "2026-12-02") == "added" and [r[0] for r in led["SCHD"]["rows"]] == ["2026-12-01", "2026-11-30", "2026-11-27"]
    # a figure that changes with no session closed since: the day held is restated, no day is invented
    assert B.take(led, "SCHD", rd(124900000999, 35.90, "2026-12-01T23:55:00"), [], "2026-12-02") == "restated" and led["SCHD"]["rows"][0] == ["2026-12-01", 35.9, round(124900000999 / 35.9, 2), 124900000999.0]
    # a fund FMP reads late in the day: Wednesday's run sees the figure FMP read on Tuesday afternoon - Monday's
    late = {}
    assert B.take(late, "X", rd(5000000123, 50.0, "2026-12-01T15:20:00"), [], "2026-12-02") == "added" and late["X"]["rows"][0][0] == "2026-11-30"
    # the day after Thanksgiving, FMP reads Wednesday's figure
    assert B.take({}, "Y", rd(5000000123, 50.0, "2026-11-27T10:00:00"), [], "2026-11-27") == "added"
    y = {}
    B.take(y, "Y", rd(5000000123, 50.0, "2026-11-27T10:00:00"), [], "2026-11-27")
    assert y["Y"]["rows"][0][0] == "2026-11-25"
    # rounded, undated, empty
    assert B.take(led, "VOO", rd(1000000000000, 669.31, "2026-11-30T10:38:30"), [], "2026-11-30") == "coarse" and "VOO" not in led
    assert B.take(led, "Z", rd(5000000123, 50.0, ""), [], "2026-11-30") == "undated" and B.take(led, "Z", None, [], "2026-11-30") == "none"
    # the ledger keeps the newest days only
    many = {"Q": {"rows": [["2020-01-01", 1.0, 1.0, 1.0]] * B.KEEP_ROWS}}
    B.take(many, "Q", rd(5000000123, 50.0, "2026-11-30T10:00:00"), [], "2026-11-30")
    assert len(many["Q"]["rows"]) == B.KEEP_ROWS and many["Q"]["rows"][0][0] == "2026-11-27"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
