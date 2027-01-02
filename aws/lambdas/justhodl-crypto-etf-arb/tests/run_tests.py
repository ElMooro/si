"""Tests for justhodl-crypto-etf-arb. No network, no AWS. Run: python run_tests.py
Counts are the funds' own of 2026-12-18 to 12-22, prices and coins those of the 2026-12-22 run."""
import datetime as dt
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
STORE = {}


class AWS:
    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(STORE[Key]).encode())}

    def put_object(self, Bucket, Key, Body, **kw):
        STORE[Key] = json.loads(Body)

    def get_parameter(self, **kw):
        raise KeyError("state")

    def put_parameter(self, **kw):
        raise AssertionError("no alert may go out here")


sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: AWS())
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "")
import lambda_function as L  # noqa: E402

DAY = dt.date(2026, 12, 22)
BTC, ETH = 47020.69, 1522.43


def fund(coin, coins, day, shares):
    return {"holdings": {"as_of": day, "rows": [[None, coin, 100.0, coins, 1.0], [None, "USD CASH (USD)", 0.0, 51576.25, 51576.25]]},
            "series": [[d, 0, n, 1.0, "issuer"] for d, n in shares]}


IBIT = fund("BITCOIN (BTC)", 698641.8522, "2026-12-22", [("2026-12-21", 1238520000), ("2026-12-22", 1234480000)])
ETHA = fund("ETHER (ETH)", 2570157.6853, "2026-12-18", [("2026-12-17", 111093284), ("2026-12-18", 112533284), ("2026-12-21", 113653284)])
FBTC = fund("BITCOIN", 166601.03, "2026-12-22", [("2026-12-08", 205278476), ("2026-12-09", 208278476)])
BITB = fund("BITCOIN", 0.0, "2026-12-21", [("2026-12-21", 61860000)])
QETH = fund("PHYSICAL ETHER", 8925.2279, "2026-12-22", [("2026-12-21", 898000), ("2026-12-22", 898000)])


def test_real_counts_give_small_gaps():
    a = L.read_gap(26.6001, BTC, IBIT, "BTC", DAY)
    assert a["signal"] == "FAIR" and abs(a["gap"]) < 0.1, a
    b = L.read_gap(15.145, ETH, QETH, "ETH", DAY)
    assert b["signal"] == "FAIR" and abs(b["gap"]) < 0.15, b


def test_a_gap_that_cannot_be_trusted_is_not_published():
    for price, coin, doc, asset, word in ((34.47, ETH, ETHA, "ETH", "share count moved"), (40.87, BTC, FBTC, "BTC", "last share count is of 2026-12-09"),
                                          (25.51, BTC, BITB, "BTC", "no coin count"), (53.0, BTC, IBIT, "BTC", "too large"), (1.0, BTC, None, "BTC", "no fund document")):
        got = L.read_gap(price, coin, doc, asset, DAY)
        assert set(got) == {"why"} and word in got["why"], got
    assert "coin count is from" in L.read_gap(26.6, BTC, IBIT, "BTC", dt.date(2027, 1, 10))["why"]


def test_a_real_gap_still_counts():
    a = L.read_gap(26.6001 * 1.012, BTC, IBIT, "BTC", DAY)
    assert a["signal"] == "PREMIUM" and 1.0 < a["gap"] < 1.3
    assert L.read_gap(15.145 * 0.98, ETH, QETH, "ETH", DAY)["signal"] == "DISCOUNT"


def test_whole_run():
    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 22, 21, 0, tzinfo=tz)
    real = L.dt.datetime
    L.dt.datetime = Clock
    try:
        STORE.update({L.FUND_KEY % k: v for k, v in (("IBIT", IBIT), ("ETHA", ETHA), ("FBTC", FBTC), ("BITB", BITB), ("QETH", QETH))})
        L.cmc_spot_prices = lambda: {"BTC": BTC, "ETH": ETH}
        px = {"IBIT": 26.6001, "ETHA": 34.47, "FBTC": 40.87, "BITB": 25.51, "QETH": 15.145, "HODL": 13.285}
        L.fmp_quotes = lambda syms: {k: {"price": v, "volume": 1, "change_pct": 0.1} for k, v in px.items()}
        got = L.lambda_handler({}, None)
        assert got["statusCode"] == 200, got
        out = STORE[L.S3_KEY]
        assert out["state"] == "QUIET" and out["signal_strength"] == 0 and not out["premium_setups"] and not out["discount_setups"]
        assert sorted(r["symbol"] for r in out["etfs"]) == ["IBIT", "QETH"]
        assert sorted(w["symbol"] for w in out["withheld"]) == ["BITB", "ETHA", "FBTC", "HODL"] and all(w["reason"] for w in out["withheld"])
        assert "ETHA" in out["why_now_explainer"] and out["recommended_trade"]["ticket"]
        L.fmp_quotes = lambda syms: {}
        assert L.lambda_handler({}, None)["statusCode"] == 200 and STORE[L.S3_KEY]["state_description"].startswith("No fund could be checked")
    finally:
        L.dt.datetime = real


if __name__ == "__main__":
    n = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            n += 1
    print("%d tests passed" % n)
