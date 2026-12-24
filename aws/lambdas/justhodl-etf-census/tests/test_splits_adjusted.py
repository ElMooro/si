"""A share split must not read as a collapse in the census (MTUM, QUAL, ITA and SOXX split on 2026-11-05)."""
import os
import pathlib
import sys
import types
from datetime import date, timedelta

HERE = pathlib.Path(__file__).resolve()
sys.path[:0] = [str(HERE.parents[1] / "source"), str(HERE.parents[4] / "aws/shared")]
SPLIT = "2026-11-05"
RECORDED = {"since": "2026-08-29", "until": "2026-12-22", "by": {"MTUM": [(SPLIT, 0.25)]}}


def boot():
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
    import boto3
    boto3.client = lambda *a, **k: types.SimpleNamespace()
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "x")
    sys.modules["fmp_bankfirst"] = types.SimpleNamespace(install=lambda: None)
    sys.modules.pop("lambda_function", None)
    import lambda_function as lf
    return lf


def prices(factor, day=SPLIT):
    out, d = [], date(2024, 6, 3)
    while d <= date(2026, 12, 18):
        if d.weekday() < 5:
            px = 200 + len(out) * 0.05
            out.append({"date": d.isoformat(), "price": px if d.isoformat() < day else px * factor, "volume": 1000000})
        d += timedelta(days=1)
    return out[::-1]


def test_recorded_split_is_taken_out_and_a_plain_fund_is_untouched():
    lf, found = boot(), []
    lf.fmp = lambda qs: prices(0.25)
    healed = lf.price_weekly("MTUM", RECORDED, found)
    assert [(e["ticker"], e["date"], e["factor"]) for e in found] == [("MTUM", SPLIT, 0.25)]
    assert lf.tech_series(healed)["dist_52w_high_pct"] == 0 and lf.tech_series(healed)["vol_52w_pct"] < 5 and lf.mom_12_1(healed) > 0
    lf.fmp = lambda qs: prices(1.0)
    plain = lf.price_weekly("SPY", RECORDED, found)
    assert len(found) == 1 and plain[-1][1] == prices(1.0)[0]["price"]


def test_a_real_halving_of_a_leveraged_fund_stays():
    lf, found = boot(), []
    lf.fmp = lambda qs: prices(0.5, "2026-03-03")                       # before the recorded calendar starts
    fell = lf.price_weekly("SMCX", dict(RECORDED, since="0000-00-00"), found)
    assert found == [] and lf.tech_series(fell)["dist_52w_high_pct"] < -45


def test_an_unrecorded_tenfold_jump_gives_no_yearly_gain():
    lf, found = boot(), []
    lf.fmp = lambda qs: prices(9.2, "2026-01-27")
    wk = lf.price_weekly("ZSL", RECORDED, found)
    assert found == [] and wk[0][0] >= "2026-01-27" and lf.mom_12_1(wk) is None
    assert lf.unexplained_break([100.0] * 400 + [15.0] + [16.0] * 400) == 0      # an old crash of a volatility fund is real


if __name__ == "__main__":
    test_an_unrecorded_tenfold_jump_gives_no_yearly_gain()
    test_recorded_split_is_taken_out_and_a_plain_fund_is_untouched()
    test_a_real_halving_of_a_leveraged_fund_stays()
    print("ok")
