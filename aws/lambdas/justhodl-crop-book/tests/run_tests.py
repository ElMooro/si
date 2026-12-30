"""Tests of cr_build (pure rules of justhodl-crop-book). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import cr_build as B  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def row(crop, cc, name, y, attr, v, unit="(1000 MT)", cy="2026", m="12"):
    return {"Commodity_Description": crop, "Country_Code": cc, "Country_Name": name, "Market_Year": str(y), "Calendar_Year": cy, "Month": m,
            "Attribute_Description": attr, "Unit_Description": unit, "Value": str(v)}


def corn_rows(years=range(1990, 2027)):
    out = []
    for y in years:
        k = y - 1990
        for cc, nm, prod, use, stocks in (("US", "United States", 200 + 5 * k, 180 + 4 * k, 40 + (k % 7) * 5), ("CH", "China", 100 + 3 * k, 110 + 3 * k, 100 + 2 * k),
                                          ("BR", "Brazil", 30 + 3 * k, 25 + 2 * k, 5)):
            out += [row("Corn", cc, nm, y, "Production", prod * 1000), row("Corn", cc, nm, y, "Domestic Consumption", use * 1000),
                    row("Corn", cc, nm, y, "Ending Stocks", stocks * 1000), row("Corn", cc, nm, y, "Exports", (prod - use) * 1000 if prod > use else 0)]
    out.append(row("Almonds, Shelled Basis", "US", "United States", 2026, "Production", 5))
    return out


def test_collect_keeps_known_crops_and_the_month_of_the_estimate():
    data, names, units, upd = B.collect(corn_rows() + [row("Corn", "US", "United States", 2026, "Production", 1, m="11")])
    assert list(data) == ["corn"] and names["CH"] == "China" and units["corn"]["Production"] == "(1000 MT)"
    assert upd["corn"][2026] == "2026-12"


def test_world_adds_countries_and_works_out_stocks_to_use():
    data, names, units, upd = B.collect(corn_rows())
    w = B.world_rows(data["corn"], units["corn"])
    last = w[-1]
    assert last["y"] == 2026 and last["prod"] == 200 + 180 + 100 + 108 + 30 + 108
    assert last["stu"] == round(100 * last["stocks"] / last["use"], 2) and "prod_yoy" in last and "stu_chg" in last
    xc = B.world_rows(data["corn"], units["corn"], skip=("CH",))
    assert xc[-1]["prod"] == last["prod"] - (100 + 108)


def test_rank_and_tightness():
    rows = [{"y": 1996 + i, "v": float(i)} for i in range(20)]
    assert B.rank_in_record(rows, "v") == 100.0
    rows[-1]["v"] = -1
    assert B.rank_in_record(rows, "v") == 0.0 and B.tightness(0.0) == "very tight" and B.tightness(50) == "normal"


def test_price_years_need_all_twelve_months():
    s = [["%d-%02d" % (2020 + (m - 1) // 12, (m - 1) % 12 + 1), 100.0 + m] for m in range(1, 31)]
    py = B.price_years(s, 9)
    assert list(py) == [2020] and py[2020] == round(sum(100.0 + m for m in range(9, 21)) / 12, 3)


def test_curve_fit_sees_a_falling_price_when_stocks_are_plenty():
    pairs = [(10 + i, 200 * (0.97 ** i)) for i in range(15)]
    f = B.curve_fit(pairs)
    assert f["corr"] < -0.99 and abs(f["slope_pct"] + 3.0) < 0.01


def test_crop_document_and_board():
    data, names, units, upd = B.collect(corn_rows())
    prices = {"PMAIZMTUSDM": [["%d-%02d" % (1990 + i // 12, i % 12 + 1), 150 + (i % 40)] for i in range(12 * 37)]}
    d = B.crop_doc("corn", data, names, units, upd, prices)
    assert d["year"] == 2026 and d["years_label"] == "2026/27" and d["producers"][0]["cc"] == "US" and d["holders"][0]["cc"] == "CH"
    assert d["now"]["stu_xc"] is not None and d["rows"][0]["y"] == 1990 and d["us"][-1]["y"] == 2026
    b = B.board([d])
    assert b[0]["n"] == "Corn" and b[0]["tight"] in ("very tight", "tight", "normal", "loose", "very loose") and b[0]["price_yoy"] is not None


def test_revisions_between_two_months_of_the_same_year_only():
    a = {"corn": {"y": 2026, "prod": 1300.0, "use": 1250.0, "stocks": 290.0, "stu": 23.2}, "wheat": {"y": 2026, "prod": 800}}
    b = {"corn": {"y": 2026, "prod": 1290.0, "use": 1251.0, "stocks": 285.0, "stu": 22.78}, "wheat": {"y": 2025, "prod": 790}}
    r = B.revisions(a, b)
    assert r == [{"k": "corn", "y": 2026, "prod": 10.0, "use": -1.0, "stocks": 5.0, "stu": 0.42}]


def test_cotton_and_sugar_use_their_own_consumption_words():
    rows = []
    for y in range(2000, 2012):
        rows += [row("Cotton", "US", "United States", y, "Production", 15000, "(1000 480 lb. Bales)"), row("Cotton", "US", "United States", y, "Domestic Use", 5000, "(1000 480 lb. Bales)"),
                 row("Cotton", "US", "United States", y, "Ending Stocks", 4000, "(1000 480 lb. Bales)")]
    data, names, units, upd = B.collect(rows)
    w = B.world_rows(data["cotton"], units["cotton"])
    assert w[-1]["use"] == 5.0 and w[-1]["stu"] == 80.0


for name, fn in list(globals().items()):
    if name.startswith("test_"):
        t(fn)
print("%d tests passed" % N[0])
