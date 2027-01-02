import cb_core as C


CSV = "FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE\nD,US,2024-01-01,5.375\nD,US,2024-01-02,NaN\nD,US,2024-09-19,4.875\nD,XM,2024-06-12,3.75\nD,US,2023-07-27,5.375\n"


def test_parse_sorts_and_drops_gaps():
    p = C.parse_csv(CSV)
    assert p["US"] == [("2023-07-27", 5.375), ("2024-01-01", 5.375), ("2024-09-19", 4.875)]
    assert p["XM"] == [("2024-06-12", 3.75)]


def test_moves_and_streak():
    obs = [("2024-01-01", 5.0), ("2024-02-01", 5.0), ("2024-03-01", 4.75), ("2024-05-01", 4.5), ("2024-06-01", 4.5001), ("2024-07-01", 4.25)]
    mv = C.moves(obs)
    assert [m[0] for m in mv] == ["2024-03-01", "2024-05-01", "2024-07-01"]
    s = C.streak(mv)
    assert s == {"dir": "cut", "count": 3, "since": "2024-03-01"}
    mv.append(("2024-09-01", 4.25, 4.5))
    assert C.streak(mv) == {"dir": "hike", "count": 1, "since": "2024-09-01"}


def test_months_and_shift():
    assert C.months_between("2024-11", "2025-02") == ["2024-11", "2024-12", "2025-01", "2025-02"]
    assert C.shift_month("2025-01", -1) == "2024-12"
    assert C.shift_month("2025-01", -12) == "2024-01"
    assert C.shift_month("2024-12", 1) == "2025-01"


def test_bank_row():
    obs = [("2023-01-01", 4.5), ("2024-09-19", 4.875), ("2024-11-08", 4.625), ("2024-12-19", 4.375), ("2025-12-01", 4.375)]
    row = C.bank_row("US", obs, [("2025-10", 3.0)], 2.8, 30000, "2025-12-01")
    assert row["country"] == "United States" and row["rate"] == 4.375
    assert row["year_ago"] == 4.625 and row["chg_12m"] == -25
    assert row["hikes_12m"] == 0 and row["cuts_12m"] == 1   # only the move on 2024-12-19 is within a year
    assert row["last_move"] == {"date": "2024-12-19", "from": 4.625, "to": 4.375, "bp": -25}
    assert row["streak"]["count"] == 2 and row["streak"]["dir"] == "cut"
    assert row["real"] == round(4.375 - 3.0, 2) and row["real_fwd"] == round(4.375 - 2.8, 2)
    assert row["market"] is False


def test_noisy_series_counts_no_moves():
    obs = [("2025-%02d-%02d" % (m, d), 10 + (d % 3) * 0.1) for m in range(1, 13) for d in range(1, 28)]
    row = C.bank_row("BR", obs, None, None, None, obs[-1][0])
    assert row["market"] is True and "last_move" not in row and "hikes_12m" not in row


def test_order_us_first_then_size():
    rows = [{"area": "JP", "ppp_bn": 6000}, {"area": "XM", "ppp_bn": 30000}, {"area": "US", "ppp_bn": 29000}, {"area": "CN", "ppp_bn": 40000}]
    assert [x["area"] for x in C.order_rows(rows)] == ["US", "CN", "XM", "JP"]


def test_aggregates_counts_and_weights():
    monthly = {"US": {"2024-01": 5.0, "2024-02": 5.25, "2025-02": 4.0}, "JP": {"2024-01": 0.1, "2024-02": 0.1, "2025-02": 0.5}}
    weights = {"US": 3, "JP": 1}
    cpi = {"US": {"2025-02": 3.0}}
    agg = C.aggregates(monthly, weights, cpi, ["2024-02", "2025-02"])
    a, b = agg
    assert a[:4] == ["2024-02", 2, 1, 0]
    assert a[7] == round((3 * 5.25 + 0.1) / 4, 2) and a[8] == round((5.25 + 0.1) / 2, 2)
    assert b[4:7] == [2, 1, 1]          # vs a year before: JP higher, US lower
    assert b[9] is None                 # fewer than five real rates
    s = C.summary([{"chg_12m": -100, "real": 1.0}, {"chg_12m": 40, "real": -0.5}, {"chg_12m": 0}], agg)
    assert s["lower_than_a_year_ago"] == 1 and s["higher_than_a_year_ago"] == 1 and s["same_as_a_year_ago"] == 1
    assert s["negative_real"] == 1 and s["with_real"] == 2
    assert "median_real_rate" not in s          # no month had five real rates


def test_noisy_years_left_out_of_monthly_counts():
    import cb_core as C
    daily = []
    v = 5.0
    for m in range(1, 13):
        for d in (3, 10, 17, 24):
            v += 0.01 if d % 2 else -0.01
            daily.append(("1999-%02d-%02d" % (m, d), round(v, 3)))
    daily.append(("2000-03-01", 6.0))
    assert C.noisy_years(C.moves(daily)) == {"1999"}
    monthly = {"XX": {"1999-01": 5.0, "1999-02": 5.1, "2000-02": 5.0, "2000-03": 6.0}}
    agg = C.aggregates(monthly, {}, {}, ["1999-02", "2000-03"], {("XX", "1999")})
    assert agg[0][2] == 0 and agg[0][3] == 0
    assert agg[1][2] == 1
