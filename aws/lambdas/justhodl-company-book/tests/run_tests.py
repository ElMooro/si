"""Tests of cb_build (pure rules of justhodl-company-book). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import cb_build as B  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def fy(y, data, cur="USD", date=None):
    return {"fiscalYear": y, "period": "FY", "date": date or "%d-09-30" % y, "reportedCurrency": cur, "data": data}


def test_series_keeps_one_row_per_year_and_the_newest_filing():
    rows = [fy(2024, {"A": 10, "B": 30}), fy(2025, {"A": 12, "B": 30}), fy(2025, {"A": 13, "B": 31}, date="2025-10-01"),
            {"fiscalYear": 2025, "period": "Q4", "date": "2025-09-30", "data": {"A": 3}}]
    s = B.series(rows)
    assert [r["y"] for r in s] == [2024, 2025] and s[-1]["items"]["A"] == 13 and s[-1]["total"] == 44
    q = B.series(rows, period="Q")
    assert len(q) == 1 and q[0]["p"] == "Q4"


def test_changes_against_the_year_before():
    s = B.series([fy(2024, {"A": 10, "B": 40}), fy(2025, {"A": 15, "B": 30})])
    ch = B.changes(s)
    assert ch[0] == {} and ch[1] == {"A": 50.0, "B": -25.0}


def test_shares_and_concentration():
    s = B.series([fy(2025, {"iPhone": 75, "Mac": 25})])
    assert B.latest_shares(s)[0] == ["iPhone", 75.0, 75.0] and B.concentration(s) == 75.0


def test_regions_read_company_labels():
    want = {"Americas Segment": "us", "UNITED STATES": "us", "Greater China Segment": "china", "Japan Segment": "japan",
            "Europe Segment": "europe", "Rest of Asia Pacific Segment": "asia", "Western Hemisphere, excluding U.S.": "latam",
            "International": "other", "Non-US": "other"}
    for k, v in want.items():
        assert B.region_of(k) == v, (k, B.region_of(k))


def test_index_regions_adds_dollar_reporters_only_and_compares_the_same_companies():
    def co(t, rows):
        return {"t": t, "geo": {"years": B.series(rows)}}
    cs = [co("A", [fy(2024, {"United States": 50, "Europe": 50}), fy(2025, {"United States": 60, "Europe": 40})])]
    cs += [co("B%d" % i, [fy(2024, {"China": 10}), fy(2025, {"China": 10})]) for i in range(25)]
    cs += [co("C%d" % i, [fy(2024, {"Japan": 10})]) for i in range(5)]
    jp = co("J", [fy(2025, {"Japan": 999})])
    jp["geo"]["years"][0]["cur"] = "JPY"
    r = B.index_regions(cs + [jp])
    assert [x["y"] for x in r] == [2024, 2025] and r[-1]["n"] == 26
    assert r[-1]["share"] == {"china": 71.43, "europe": 11.43, "us": 17.14}
    same = r[-1]["same"]
    assert same["n"] == 26 and same["change"]["us"] == 2.86 and same["change"]["europe"] == -2.86
    assert B.index_regions(cs[:1] + [co("Z%d" % i, [fy(2023, {"China": 1})]) for i in range(3)])[0]["y"] == 2023


def test_pay_finds_the_chief_executive_and_keeps_sec_links_only():
    pay = [{"year": 2025, "nameAndPosition": "Pat Doe Chief Executive Officer", "salary": 1e6, "stockAward": 8e6, "total": 10e6,
            "link": "https://www.sec.gov/Archives/x"},
           {"year": 2025, "nameAndPosition": "Lee Roe CFO", "total": 4e6, "link": "https://example.com/x"},
           {"year": 2024, "nameAndPosition": "Pat Doe CEO", "total": 8e6}]
    p = B.pay_rows(pay)
    assert p["year"] == 2025 and p["people"][0]["ceo"] and p["people"][1]["link"] is None
    assert p["ceo"] == [[2024, 8000000], [2025, 10000000]]
    board = B.ceo_pay_board([{"t": "X", "name": "X Co", "pay": p}])
    assert board[0]["change"] == 25.0 and board[0]["stock_share"] == 80.0
    tiny = B.pay_rows([{"year": 2025, "nameAndPosition": "A CEO", "total": 5e6}, {"year": 2024, "nameAndPosition": "A CEO", "total": 1}])
    assert B.ceo_pay_board([{"t": "Y", "pay": tiny}])[0]["change"] is None


def test_listings_split_ahead_and_past():
    cal = [{"symbol": "NEW", "date": "2027-01-05", "company": "New Co", "actions": "Expected"},
           {"symbol": "OLD", "date": "2026-12-01", "company": "Old Co", "actions": "Priced"}]
    pro = [{"symbol": "OLD", "filingDate": "2026-11-20", "pricePublicPerShare": 10, "pricePublicTotal": 1e8, "url": "https://www.sec.gov/a"}]
    r = B.ipo_rows(cal, pro, "2026-12-30")
    assert [x["t"] for x in r["ahead"]] == ["NEW"] and r["past"][0]["price"] == 10 and r["past"][0]["size"] == 1e8


def test_company_document_shape():
    c = B.company("AAPL", "Apple", "Tech", [fy(2025, {"iPhone": 2, "Mac": 1})], [fy(2025, {"Americas Segment": 3})], [{"name": "A", "title": "CEO"}], [])
    assert c["product"]["now"][0][0] == "iPhone" and c["geo"]["regions"][2025] == {"us": 3} and c["execs"][0]["name"] == "A"


for name, fn in list(globals().items()):
    if name.startswith("test_"):
        t(fn)
print("%d tests passed" % N[0])
