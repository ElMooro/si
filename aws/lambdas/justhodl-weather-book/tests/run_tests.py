"""Tests of wx_build (pure rules of justhodl-weather-book). Run: python3 run_tests.py"""
import os
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import wx_build as B  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def table(year, base=20.0, bump=0.0):
    d0 = date(year, 1, 1)
    days = [d0 + timedelta(days=i) for i in range((date(year + 1, 1, 1) - d0).days)]
    head = "Product: Daily Heating Degree Days\nRegions: CPC::Regions::CensusDivisions\nWeights: UtilityGas\nRegion|" + "|".join(d.strftime("%Y%m%d") for d in days)
    rows = []
    for reg in ["1", "2", "CONUS"]:
        vals = []
        for d in days:
            winter = 1.0 if d.month in (11, 12, 1, 2, 3) else 0.1
            vals.append(str(int(round((base + bump) * winter))))
        rows.append(reg + "|" + "|".join(vals))
    return head + "\n" + "\n".join(rows)


def test_parse_reads_dates_and_regions_and_drops_missing_days():
    t_ = B.parse("Product: x\nRegion|20260101|20260102|20260103\n1|10|-9999|12\nCONUS|20|21|22\n")
    assert t_["1"] == {"2026-01-01": 10.0, "2026-01-03": 12.0} and t_["CONUS"]["2026-01-02"] == 21.0


def series(years=range(2010, 2027), bump_year=2026, bump=10.0):
    return B.merge([B.parse(table(y, bump=bump if y == bump_year else 0.0)) for y in years])["CONUS"]


def test_normal_is_the_ten_years_before():
    s = series()
    assert B.normal(s, date(2026, 1, 15)) == 20.0 and B.normal(s, date(2012, 1, 15)) is None   # too few years before 2012


def test_windows_compare_with_normal_and_last_year():
    s = series()
    w = B.window(s, date(2026, 1, 1), date(2026, 1, 7))
    assert w["days"] == 7 and w["actual"] == 210.0 and w["normal"] == 140.0 and w["vs_normal"] == 50.0 and w["vs_last_year"] == 50.0
    assert B.season_start(date(2026, 1, 5), "gas") == date(2025, 7, 1) and B.season_start(date(2026, 9, 5), "gas") == date(2026, 7, 1)
    assert B.season_start(date(2026, 9, 5), "cdd") == date(2026, 1, 1)


def test_months_and_winters():
    s = series()
    m = B.months(s, since=2020)
    jan26 = next(x for x in m if x[0] == "2026-01")
    assert jan26[3] == 50.0 and jan26[4] == 50.0 and m[-1][0] == "2026-12"
    w = B.winters(s, since=2024)
    assert w[0][0] == "2024/25" and w[0][3] == 0.0 and w[1][3] > 0


def test_forecast_against_normal():
    s = series()
    f = B.forecast_window({"2026-12-31": 25.0, "2027-01-01": 25.0}, s)
    assert f["days"] == 2 and f["normal"] == 41.0 and f["vs_normal"] == round(100 * (50 / 41 - 1), 1)   # 2027 normal holds the cold 2026


def test_gas_link_counts_cold_and_warm_months():
    rows, prices = [], {}
    p = 3.0
    for y in range(2000, 2026):
        for mo in (11, 12, 1, 2, 3):
            yy = y if mo >= 11 else y + 1
            vsn = 15.0 if (y + mo) % 2 else -15.0
            rows.append(["%04d-%02d" % (yy, mo), 100, 100, vsn, None])
    for y in range(1999, 2028):
        for mo in range(1, 13):
            prices["%04d-%02d" % (y, mo)] = 3.0
    for r in rows:
        y, mo = int(r[0][:4]), int(r[0][5:7])
        prev = "%04d-%02d" % (y - (mo == 1), (mo - 2) % 12 + 1)
        prices[r[0]] = prices[prev] * (1.1 if r[3] > 0 else 0.95)
    g = B.gas_link(rows, prices)
    assert g["n"] >= 100 and g["cold_up"] == 100 and g["warm_up"] == 0 and g["corr"] > 0.5


def test_build_puts_the_lower_48_first():
    s = B.merge([B.parse(table(y)) for y in range(2010, 2027)])
    doc = B.build({"gas": s, "hdd": s, "cdd": s}, {}, {}, date(2026, 12, 30))
    assert doc["regions"][0]["r"] == "CONUS" and doc["regions"][0]["gas"]["week"]["days"] == 7 and doc["regions"][0]["gas"]["months"]
    assert "winters" in doc["regions"][0]["gas"] and "winters" not in doc["regions"][0]["cdd"]


for name, fn in list(globals().items()):
    if name.startswith("test_"):
        t(fn)
print("%d tests passed" % N[0])
