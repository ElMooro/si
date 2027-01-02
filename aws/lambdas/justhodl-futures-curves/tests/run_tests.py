"""Tests of fc_build (pure rules of justhodl-futures-curves). Run: python3 run_tests.py"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import fc_build as B  # noqa: E402
import strict_test as S  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def test_candidates():
    c = B.candidates("SI", "HKNUZ", 2026, 12, span=13)
    assert c == ["SIZ26", "SIH27", "SIK27", "SIN27", "SIU27", "SIZ27"], c
    assert B.contract_month("CLH27") == (2027, 3) and B.label(2027, 3) == "Mar 27"


def test_curve_backwardation_and_contango():
    contracts = ["CLF27", "CLG27", "CLH27", "CLJ27", "CLK27", "CLM27", "CLN27", "CLQ27", "CLU27", "CLV27", "CLX27", "CLZ27", "CLF28"]
    back = {c: 80 - i for i, c in enumerate(contracts)}
    m = B.curve_metrics(contracts, back)
    assert m["shape"] == "backwardation" and m["roll_yield"] > 0.1 and m["carry_1y"] > 0 and m["far"] == "CLF28", m
    assert abs(m["roll_yield"] - ((80 / 79) ** 12 - 1)) < 1e-9
    up = {c: 3 + 0.05 * i for i, c in enumerate(contracts)}
    m = B.curve_metrics(contracts, up)
    assert m["shape"] == "contango" and m["roll_yield"] < 0 and m["carry_1y"] < 0
    assert B.curve_metrics(["CLF27"], {"CLF27": 1}) is None


def test_live_contracts_drop_expired():
    bars = {"CLF27": [["2026-12-10", 80, 1], ["2026-12-15", 81, 1]], "CLG27": [["2026-12-22", 79, 1]], "CLH27": [["2026-12-22", 78, 1]],
            "CLJ27": []}
    assert B.live_contracts(bars, "2026-12-22") == ["CLG27", "CLH27"]
    bars["GCZ26"] = [["2026-12-22", 3600, 1]]
    assert "GCZ26" not in B.live_contracts(bars, "2026-12-22")
    assert B.close_on(bars["CLF27"], "2026-12-12") == 80 and B.close_on(bars["CLF27"], "2026-12-01") is None


def test_roll_dates_are_on_or_before_the_24th():
    days = ["2024-01-%02d" % d for d in range(2, 32)] + ["2024-02-%02d" % d for d in range(1, 30)]
    rd = B.roll_dates(days)
    assert rd == ["2024-01-24", "2024-02-24"], rd
    days = [d for d in days if d not in ("2024-02-24", "2024-02-23")]
    assert B.roll_dates(days)[-1] == "2024-02-22"


def _closes(market, months, slope_of, price_of):
    spec = B.EIA[market]
    out = {s: {} for s in spec["c"]}
    for i, m in enumerate(months):
        d = m + "-20"
        p, s = price_of(i), slope_of(i)
        out[spec["c"][0]][d] = p
        out[spec["c"][1]][d] = p / (1 + s)
        out[spec["c"][2]][d] = p / (1 + s) ** 2
        out[spec["c"][3]][d] = p / (1 + s) ** 3
    return out


def _months(y0, y1):
    return ["%04d-%02d" % (y, m) for y in range(y0, y1 + 1) for m in range(1, 13)]


def test_monthly_return_is_contract2_to_next_contract1():
    months = _months(1990, 1991)
    cl = _closes("CL", months, lambda i: 0.01, lambda i: 20 + i)
    mon = B.monthly("CL", cl)
    assert len(mon) == len(months) - 1
    m, slope, r = mon[0]
    assert m == "1990-01" and abs(slope - 0.01) < 1e-9
    assert abs(r - (21 / (20 / 1.01) - 1)) < 1e-9


def test_rule_wins_when_backwardation_pays():
    months = _months(1986, 2023)
    # backwardated months are followed by gains, contango months by losses: the rule must beat always holding
    sl = lambda i: 0.02 if (i // 3) % 2 == 0 else -0.02
    px = [50.0]
    for i in range(1, len(months)):
        px.append(px[-1] * (1.03 if sl(i - 1) > 0 else 0.95) * (1 + sl(i - 1)))
    cl = _closes("CL", months, sl, lambda i: px[i])
    mon = B.monthly("CL", cl)
    rec = S.strict_record(B.timing_rows(mon), kind="funds", survivor="free", set_from="1986-01")
    assert rec["late"]["net_ann"] > rec["late"]["base_ann"] and rec["verdict"] in ("pass", "after_costs"), rec["late"]
    h = B.hit_rates(mon)
    assert h["late"]["backwardation"]["up"] == 1.0 and h["late"]["contango"]["up"] == 0.0


def test_gasoline_joins_its_two_series():
    months = _months(2005, 2007)
    spec = B.EIA["RB"]
    closes = {}
    for i, m in enumerate(months):
        d = m + "-20"
        old = m < spec["switch"]
        ids = spec["old"] if old else spec["c"]
        base = 1.5 if old else 2.5
        for k, sid in enumerate(ids):
            closes.setdefault(sid, {})[d] = base - 0.01 * k
    mon = B.monthly("RB", closes)
    assert all(abs(r) < 0.05 for _, _, r in mon), [x for x in mon if abs(x[2]) >= 0.05]
    assert "2006-05" not in [x[0] for x in mon]


def test_pick_and_equal_rows():
    mons = {"CL": [("2000-01", 0.02, 0.05)], "HO": [("2000-01", -0.01, -0.02)], "RB": [("2000-01", 0.01, 0.01)], "NG": [("2000-01", -0.03, 0.1)]}
    p = B.pick_rows(mons)
    assert p[0][1] == ["CL"] and abs(p[0][2] - 0.05) < 1e-12 and abs(p[0][3] - 0.035) < 1e-12
    e = B.equal_rows(mons)
    assert e[0][1] == ["CL", "RB"] and abs(e[0][2] - 0.015) < 1e-12


def test_history_and_signal():
    months = _months(1990, 1992)
    cl = _closes("CL", months, lambda i: 0.01 * (1 if i < 12 else -1), lambda i: 20.0)
    h = B.slope_history("CL", cl)
    assert h[0][0] == "1990-01" and h[0][4] is None and h[12][4] < 0
    assert B.signal_today({"f1": 2, "f2": 1}) == "hold" and B.signal_today({"f1": 1, "f2": 2}) == "out" and B.signal_today(None) is None


def test_rule_was_fixed_before_any_test():
    assert B.RULE["fitted"] is False and B.RULE["set_before"] == "2011-01" and B.ROLL_DAY == 24
    assert len(B.ROOTS) == 24 and len({r[0] for r in B.ROOTS}) == 24 and set(B.TEST) <= {r[0] for r in B.ROOTS}


def _weekly(y0, y1, f):
    from datetime import date, timedelta
    d, out = date(y0, 1, 5), {}
    while d.year <= y1:
        out[d.isoformat()] = f(d)
        d += timedelta(days=7)
    return out


def test_five_year_average_of_the_same_week():
    ser = _weekly(2000, 2008, lambda d: 100.0 + (10 if d.year == 2008 else 0))
    fy = B.five_year(ser)
    last = max(fy)
    v, avg, lo, hi = fy[last]
    assert v == 110 and abs(avg - 100) < 1e-9 and lo == 100 and hi == 100
    assert min(fy) >= "2004-01-01"           # needs four earlier years
    t = B.stock_today(ser)
    assert abs(t["surplus"] - 0.1) < 1e-9 and len(t["band"]) <= 53


def test_stock_rule_holds_when_stocks_are_short():
    ser = _weekly(1990, 2024, lambda d: 100.0 + (-10 if (d.year % 2) else 10))
    fy = B.five_year(ser)
    mon = [("%04d-%02d" % (y, m), 0.01 if y % 3 else -0.01, 0.02) for y in range(1996, 2024) for m in range(1, 13)]
    rows = B.stock_rows(mon, fy)
    held = [r for r in rows if r[1] == ["hold"]]
    assert held and all(int(r[0][:4]) % 2 == 1 for r in held if r[0][5:] not in ("01",)), held[:3]
    back = B.stock_rows(mon, fy, need_back=True)
    assert all(int(r[0][:4]) % 3 != 0 for r in back if r[1] == ["hold"])
    h = B.stock_hits(mon, fy)
    assert h["late"]["below"]["n"] > 0 and h["late"]["above"]["n"] > 0
    assert B.surplus_at(fy, "2023-06-30")[1] < 0


def test_combine_markets():
    a = [("2000-01", ["hold"], 0.04, 0.04), ("2000-02", ["cash"], 0.0, -0.02)]
    b = [("2000-01", ["cash"], 0.0, 0.02), ("2000-02", ["hold"], 0.01, 0.01)]
    c = [("2000-01", ["hold"], 0.01, 0.01), ("2000-02", ["hold"], 0.03, 0.03)]
    rows = B.combine({"CL": a, "HO": b, "RB": c})
    assert rows[0][1] == ["CL", "RB"] and abs(rows[0][2] - 0.05 / 3) < 1e-12 and abs(rows[0][3] - 0.07 / 3) < 1e-12
    assert B.combine({"CL": a, "HO": b}) == []


for name, fn in list(globals().items()):
    if name.startswith("test_") and callable(fn):
        t(fn)
print("%d tests passed" % N[0])
