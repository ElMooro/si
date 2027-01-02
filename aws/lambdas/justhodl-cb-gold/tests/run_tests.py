"""Pure tests of cg_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import cg_build as B  # noqa: E402

T = B.OZ_PER_TONNE


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.add_months(m, 1)
    return out


def row(cid, name, fn, a="1950-12", b="2026-10", freq="M"):
    return {"id": "%s.RGV_REVS_FTO.%s" % (cid, freq), "name": name + ": Gold held in reserves", "obs": [[m + "-01", fn(i)] for i, m in enumerate(months(a, b))]}


def test_pick_prefers_monthly_and_names_groups():
    g = B.pick_series([row("ETH", "Ethiopia", lambda i: 5.0, freq="A"), row("ETH", "Ethiopia", lambda i: 6.0, freq="M"), row("G001", "World", lambda i: 1e9)])
    assert g["ETH"]["freq"] == "M" and g["G001"]["name"] == "World" and B.is_group("G001") and not B.is_group("GBR")


def test_country_row_changes_in_tonnes():
    g = B.pick_series([row("POL", "Poland", lambda i: 100 * T + i * T, a="2020-01", b="2026-10")])
    r = B.country_row("POL", g["POL"], {}, {}, 1000 * T)
    assert r["t"] == 181.0 and r["c1"] == 1.0 and r["c12"] == 12.0 and r["streak"] == 81 and r["share_world"] == 18.1, r


def test_share_of_reserves_and_price():
    oz = {"2026-10": 2e6}
    gold = {"AAA": {"name": "A", "freq": "M", "oz": oz}, **{c: {"name": c, "freq": "M", "oz": {"2026-10": 2e6}} for c in ("BBB", "CCC", "DDD", "EEE")}}
    mv = {c: {"2026-10": 10e9} for c in gold}
    ex = {c: {"2026-10": 2e9} for c in gold}
    assert B.implied_price(gold, mv, ex) == {"2026-10": 4000.0}
    assert B.country_row("AAA", gold["AAA"], mv, ex, 4e6)["share_res"] == 80.0


def test_yearly_net_and_add_months():
    oz = {"2024-12": 100 * T, "2025-06": 120 * T, "2025-12": 150 * T, "2026-10": 160 * T}
    assert B.yearly_net(oz) == [[2025, 50.0], [2026, 10.0]], B.yearly_net(oz)
    assert B.add_months("2026-12", 1) == "2027-01" and B.add_months("2026-01", -13) == "2024-12"


def test_buy_test_verdict():
    ks = months("1960-01", "2026-10")
    world, price = {}, {}
    p = 100.0
    for i, m in enumerate(ks):
        world[m] = 1e9 + (5e7 if (i // 24) % 5 == 0 else 0) * (i % 24)   # a buying burst every ten years
        price[m] = p
        p *= 1.004
    t = B.buy_test(world, price)
    assert t["early"]["all_n"] > 100 and t["late"]["all_n"] > 100 and t["verdict"] in ("no edge", "held up in both periods", "too few months to judge"), t


def test_build_world_first_and_read():
    rows = [row("G001", "World", lambda i: 1e9), row("USA", "United States", lambda i: 261.5e6), row("CHN", "China", lambda i: 50e6 + i * 1e4, a="1977-12"),
            row("G110", "Advanced Economies", lambda i: 7e8)]
    doc = B.build(B.pick_series(rows), {}, {}, date(2026, 12, 30))
    assert doc["countries"][0]["c"] == "USA" and doc["groups"][0]["c"] == "G001" and doc["world"]["t"] == 31103.5
    assert "Central banks hold 31,104 tonnes" in doc["read"] and "China" in doc["read"], doc["read"]
    assert doc["world_years"][0][0] == 1951 and "USA" in doc["lines"]


def test_reserves_rows_and_falls():
    ser = {m: 100e9 * (1 - 0.02 * i) if i >= 6 else 100e9 for i, m in enumerate(months("2025-01", "2026-10"))}
    rows = B.reserve_rows({"TUR": ser, "G001": {"2026-10": 12000e9}}, {"TUR": "Turkey"})
    t = [r for r in rows if r["c"] == "TUR"][0]
    assert t["n"] == "Turkey" and t["falling"] and t["p6"] < -10 and t["dd"] < 0 and t["bn"] == round(ser["2026-10"] / 1e9, 1), t
    w = [r for r in rows if r["c"] == "G001"][0]
    assert w["group"] and w["n"] == "World"


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
