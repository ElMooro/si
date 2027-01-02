"""Pure tests of fi_build (no network)."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import fi_build as B  # noqa: E402

CSV = """財務省,,,,,,,,,,,,,,
(amount:100 million Yen),,,,,,,,,,,,,,
年,月,日,Year,Month,Day,金額(amount),売買通貨,Currency pairs,,,,,,
平成3年,5月,13日,1991,May,13,139,米ドル売り・日本円買い,the US dollar (sold) the Japanese yen (bought),,,,,,
,6月,10日,,Jun,10,211,米ドル売り・日本円買い,the US dollar (sold) the Japanese yen (bought),,,,,,
,,13日,,,13,213,米ドル売り・日本円買い,the US dollar (sold) the Japanese yen (bought),,,,,,
平成3年4～6月期計,,,April - June 1991,,,563,,,,,,,,
平成3年,8月,19日,1991,Aug,19,139,米ドル売り・独マルク買い,the US dollar (sold) the German mark (bought),,,,,,
平成23年,10月,31日,2011,Oct,31,"80,722",米ドル買い・日本円売り,the US dollar (bought) the Japanese yen (sold),,,,,,
令和4年,9月,22日,2022,Sep,22,"28,382",米ドル売り・日本円買い,the US dollar (sold) the Japanese yen (bought),,,,,,
"""


def rates_line(start, n, fn):
    d = date.fromisoformat(start)
    return {(d + timedelta(days=i)).isoformat(): fn(i) for i in range(n) if (d + timedelta(days=i)).weekday() < 5}


def test_parse_carries_year_and_month_and_skips_totals():
    days = B.parse(CSV)
    assert [r["d"] for r in days] == ["1991-05-13", "1991-06-10", "1991-06-13", "1991-08-19", "2011-10-31", "2022-09-22"], days
    assert days[4]["bn"] == 8072.2 and days[4]["yen"] == "sold" and days[0]["yen"] == "bought" and days[3]["yen"] is None


def test_episodes_group_by_direction_and_gap():
    eps = B.episodes(B.parse(CSV))
    assert [(e["start"], e["end"], e["days"]) for e in eps][:2] == [("1991-05-13", "1991-06-13", 3), ("1991-08-19", "1991-08-19", 1)], eps
    assert eps[0]["bn"] == 56.3 and len(eps) == 4


def test_after_and_worked():
    rt = rates_line("2022-09-01", 260, lambda i: 145.0 - i * 0.05)
    e = {"start": "2022-09-22", "end": "2022-09-22", "yen": "bought", "bn": 2838.2, "days": 1}
    e["chg"] = B.after(rt, e, max(rt))
    assert e["chg"]["before"] is not None and e["chg"]["3m"] < 0 and B.worked(e) is True, e


def test_rate_on_steps_back_over_weekends():
    rt = {"2026-12-25": 150.0}
    assert B.rate_on(rt, "2026-12-27") == 150.0 and B.rate_on(rt, "2026-12-23", before=False) == 150.0 and B.rate_on(rt, "2026-12-01") is None


def test_build_reads_and_totals():
    rt = rates_line("1990-01-01", 13000, lambda i: 130.0 + (i % 400) * 0.02)
    doc = B.build(B.parse(CSV), rt, date(2026, 12, 30))
    assert doc["totals"]["days"] == 6 and doc["last"]["start"] == "2022-09-22" and "buying yen with 2,838 billion yen" in doc["read"], doc["read"]
    assert doc["years"][0]["y"] == 1991 and doc["years"][0]["bought"] == 56.3 and doc["years"][0]["other"] == 13.9
    assert set(doc["test"]) == {"bought_early", "bought_late", "sold_early", "sold_late"} and doc["line"][0][0] >= "1990-01-01"


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
