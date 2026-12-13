import im_core as M


def test_member_return():
    spy = {"d": 0.5, "w": -1.0}
    assert abs(M.member_return("1d", {"pc": 100, "c": 102}, spy) - 2.0) < 1e-9
    assert M.member_return("1w", {"x5": 3.0}, spy) == 2.0
    assert M.member_return("1m", {"x21": 1.0}, spy) is None


def test_cap_points_sum_to_index_change():
    # two members, 60/40 at the start; A +10%, B -5%; index at 1000 -> 1000*(.6*1.1+.4*.95)=1040
    w_start = {"A": 60.0, "B": 40.0}
    rets = {"A": 10.0, "B": -5.0}
    w_now = M.roll_weights(w_start, rets)
    pts, w0 = M.cap_points(1000.0, w_now, rets)
    assert abs(w0["A"] - 0.6) < 1e-9
    assert abs(pts["A"] - 60.0) < 1e-9 and abs(pts["B"] + 20.0) < 1e-9
    assert abs(sum(pts.values()) - 40.0) < 1e-9


def test_price_points():
    # divisor from today's prices; A went 90 -> 100, B 200 -> 190
    pts, div = M.price_points({"A": 100.0, "B": 190.0}, {"A": 100 * (100 / 90 - 1), "B": 100 * (190 / 200 - 1)}, 290.0 / 0.5)
    assert abs(div - 0.5) < 1e-12
    assert abs(pts["A"] - 20.0) < 1e-9 and abs(pts["B"] + 20.0) < 1e-9


def test_rollup():
    rows = M.rollup({"A": 5.0, "B": -8.0, "C": 1.0}, {"A": 1, "B": -2, "C": 1}, {"A": .2, "B": .3, "C": .5}, {"A": "Tech", "B": "Energy", "C": "Tech"})
    assert rows[0]["group"] == "Energy" and rows[1]["pts"] == 6.0 and rows[1]["up"] == 2
