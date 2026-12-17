"""Engine tests: python tests/run_tests.py (pure modules only, no network, no bucket)."""
import io
import os
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import cb_build as B   # noqa: E402
import cb_funds as F   # noqa: E402
import cb_sec as S     # noqa: E402

PASSED, FAILED = [], []


def test(fn):
    try:
        fn()
        PASSED.append(fn.__name__)
    except Exception as exc:  # noqa: BLE001
        FAILED.append((fn.__name__, repr(exc)))
    return fn


def make_zip():
    sub = "ACCESSION_NUMBER\tFILING_DATE\tSUBMISSIONTYPE\tCIK\tPERIODOFREPORT\n" \
          "A1\t14-NOV-2026\t13F-HR\t1\t30-SEP-2026\n" \
          "A2\t20-NOV-2026\t13F-HR/A\t1\t30-SEP-2026\n" \
          "B1\t13-NOV-2026\t13F-HR\t2\t30-SEP-2026\n" \
          "C1\t13-NOV-2026\t13F-HR\t3\t30-SEP-2026\n" \
          "X1\t13-NOV-2026\t13F-NT\t1\t30-SEP-2026\n"
    cov = "ACCESSION_NUMBER\tFILINGMANAGER_NAME\tAMENDMENTTYPE\nA1\tFund One\t\nA2\tFund One\tNEW HOLDINGS\nB1\tFund Two\t\nC1\tNot followed\t\n"
    info = "ACCESSION_NUMBER\tNAMEOFISSUER\tTITLEOFCLASS\tCUSIP\tVALUE\tSSHPRNAMT\tSSHPRNAMTTYPE\tPUTCALL\n" \
           "A1\tAAA INC\tCOM\t000000001\t1000\t10\tSH\t\n" \
           "A1\tAAA INC\tCOM\t000000001\t500\t5\tSH\t\n" \
           "A1\tBBB CORP\tCOM\t000000002\t300\t3\tSH\t\n" \
           "A1\tBBB CORP\tCALL\t000000002\t900\t9\tSH\tCall\n" \
           "A1\tBOND\tNOTE\t000000003\t900\t9\tPRN\t\n" \
           "A2\tCCC CO\tCOM\t000000004\t200\t2\tSH\t\n" \
           "B1\tAAA INC\tCOM\t000000001\t800\t8\tSH\t\n" \
           "C1\tAAA INC\tCOM\t000000001\t800\t8\tSH\t\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SUBMISSION.tsv", sub)
        zf.writestr("COVERPAGE.tsv", cov)
        zf.writestr("INFOTABLE.tsv", info)
    buf.seek(0)
    return zipfile.ZipFile(buf)


@test
def reader_keeps_followed_long_shares():
    f = S.read_window(make_zip(), [1, 2])
    assert set(f) == {"A1", "A2", "B1"}, f.keys()
    assert f["A1"]["lines"]["000000001"][:2] == [15.0, 1500.0]
    assert "000000003" not in f["A1"]["lines"]                    # principal amount, not shares
    assert f["A1"]["lines"]["000000002"][:2] == [3.0, 300.0]      # the call is left out
    assert f["A2"]["amend"] == "NEW HOLDINGS" and f["A1"]["name"] == "Fund One"
    assert S.window_period(f) == "2026-09-30"


@test
def standing_adds_new_holdings_and_restates():
    f = S.read_window(make_zip(), [1, 2])
    st = S.standing(f)
    assert set(st[1]["lines"]) == {"000000001", "000000002", "000000004"}
    f2 = dict(f)
    f2["A3"] = {"cik": 1, "filed": "2026-12-01", "type": "13F-HR/A", "period": "2026-09-30", "amend": "RESTATEMENT", "name": "",
                "lines": {"000000009": [1.0, 10.0, "Z"]}}
    assert set(S.standing(f2)[1]["lines"]) == {"000000009"}
    # an amendment marked "new holdings" that is the list again restates
    f3 = dict(f)
    f3["A2"] = dict(f["A2"], lines={"000000001": [15.0, 1500.0, "AAA"], "000000002": [3.0, 300.0, "BBB"]})
    assert S.standing(f3)[1]["lines"]["000000001"][0] == 15.0


@test
def merge_by_accession():
    bank = {}
    f = S.read_window(make_zip(), [1, 2])
    assert S.merge(bank, f) == 3 and S.merge(bank, f) == 0


@test
def quarter_helpers():
    assert S.quarter_before("2026-03-31") == "2025-12-31"
    assert S.d_iso("30-SEP-2026") == "2026-09-30" and S.is_quarter_end("2026-06-30") and not S.is_quarter_end("2026-06-29")
    assert B.month_add("2026-11", 2) == "2027-01"


def books():
    # three stock pickers, one quant; AAA in every picker's top ten
    def fund(style, pos):
        return {"style": style, "name": style, "positions": pos}
    return {1: fund("fundamental", {"AAA": [10, 500], "BBB": [5, 300], "ETF1": [1, 200]}),
            2: fund("fundamental", {"AAA": [8, 400], "CCC": [2, 100]}),
            3: fund("activist", {"AAA": [1, 50], "DDD": [9, 950]}),
            4: fund("quant", {"AAA": [1, 1], "EEE": [99, 99]})}


@test
def quarter_stats_counts():
    st, summ = B.quarter_stats(books(), lambda t: not t.startswith("ETF"))
    assert st["AAA"]["n"] == 4 and st["AAA"]["nf"] == 3 and st["AAA"]["t10"] == 3
    assert "ETF1" not in st
    assert abs(sum(s["w"] for s in st.values()) * 4 - (4 - 0.2)) < 1e-9     # ETF weight left out of fund 1
    assert summ["funds"] == 4 and summ["pickers"] == 3 and summ["overlap"] is not None
    assert B.basket(st, n=2) == ["AAA", "BBB"] or B.basket(st, n=2)[0] == "AAA"


@test
def long_board_ranks_crowded_and_fragile_first():
    st, _ = B.quarter_stats(books(), lambda t: not t.startswith("ETF"))
    st["ZZZ"] = {"n": 3, "nf": 1, "t10": 0, "sh": 1.0, "w": 0.001}
    market = {"AAA": {"mcap": 5e10, "close": 100.0, "adv_sh": 1.0, "ret1m": -15.0, "vol": 60.0, "short_pct": 5.0, "fee": 2.0},
              "ZZZ": {"mcap": 5e10, "close": 100.0, "adv_sh": 1e6, "ret1m": 10.0, "vol": 15.0, "short_pct": 1.0, "fee": 0.3},
              "BBB": {"mcap": 5e8, "close": 10.0}}
    rows = B.long_board(st, {}, market)
    assert [r["t"] for r in rows] == ["AAA", "ZZZ"], [r["t"] for r in rows]       # BBB too small, others too few holders
    assert rows[0]["score"] > rows[1]["score"] and rows[0]["level"] in ("Very high", "High")
    assert rows[0]["exit_days"] == 20.0 / (0.2 * 1.0)


@test
def short_board_squeeze():
    market = {"A": {"mcap": 1e9, "short_pct": 30.0, "dtc": 8.0, "fee": 40.0, "ret1m": 25.0},
              "B": {"mcap": 1e9, "short_pct": 2.0, "dtc": 1.0, "fee": 0.3, "ret1m": -5.0},
              "C": {"mcap": 1e8, "short_pct": 50.0}}
    rows = B.short_board(market)
    assert [r["t"] for r in rows] == ["A", "B"] and rows[0]["score"] > rows[1]["score"]


@test
def basket_record():
    closes = {"AAA": {"2026-01": 100, "2026-02": 110, "2026-03": 121, "2026-04": 121},
              "BBB": {"2026-01": 50, "2026-02": 50, "2026-03": 55, "2026-04": 50}}
    bench = {"2026-01": 10, "2026-02": 10.5, "2026-03": 10.5, "2026-04": 10.0}
    rows = B.basket_months([("2025-11-30", ["AAA", "BBB"]), ("2026-01-31", ["AAA"])], closes, bench, "2026-04")
    assert [r["m"] for r in rows] == ["2026-02", "2026-03", "2026-04"], rows
    assert abs(rows[0]["basket"] - 0.05) < 1e-9 and abs(rows[1]["basket"] - 0.1) < 1e-9   # second basket from 2026-03 on
    assert abs(rows[0]["bench"] - 0.05) < 1e-9
    y = B.yearly(rows)
    assert y[0]["year"] == "2026" and y[0]["months"] == 3
    g = B.growth(rows, "basket")
    assert g[-1][0] == round(1.05 * 1.1 * 1.0, 5)


@test
def rolling_and_yoy():
    rows = [{"m": B.month_add("2024-01", i), "basket": 0.01, "bench": 0.0} for i in range(14)]
    r = B.rolling12(rows)
    assert len(r) == 3 and abs(r[0]["spread"] - round(100 * (1.01 ** 12 - 1), 2)) < 1e-6
    s = B.quarter_change([{"period": "2025-09-30", "overlap": 5.0}, {"period": "2026-09-30", "overlap": 7.5}], "overlap")
    assert s[1]["overlap_yoy"] == 2.5 and s[0]["overlap_yoy"] is None


@test
def pct_rank_and_levels():
    r = B.pct_rank({"a": 1, "b": 2, "c": 3, "d": None})
    assert r["a"] < r["b"] < r["c"] and "d" not in r
    assert B.level(85) == "Very high" and B.level(10) == "Normal" and B.level(None) is None


@test
def funds_resolve():
    mgrs = [(1167483, "TIGER GLOBAL MANAGEMENT LLC", 2e10), (999, "MAVERICK CAPITAL LTD", 5e9), (998, "MAVERICK CAPITAL TINY", 1e6),
            (1595888, "JANE STREET GROUP, LLC", 1e11)]
    out, missing = F.resolve(mgrs)
    by = {f["pattern"]: f for f in out}
    assert by["TIGER GLOBAL MANAGEMENT"]["cik"] == 1167483
    assert by["MAVERICK CAPITAL"]["cik"] == 999
    assert all(f["cik"] != 1595888 for f in out)
    assert by["CITADEL ADVISORS"]["cik"] == 1423053          # fixed CIK kept for older quarters
    styles = {f["style"] for f in out}
    assert styles <= {"fundamental", "activist", "multi", "quant", "macro"}
    assert len({f["cik"] for f in out}) == len(out)


if __name__ == "__main__":
    for name, err in FAILED:
        print("FAIL", name, err)
    print("%d passed, %d failed" % (len(PASSED), len(FAILED)))
    sys.exit(1 if FAILED else 0)
