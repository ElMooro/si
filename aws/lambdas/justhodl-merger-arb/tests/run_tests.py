"""Tests for justhodl-merger-arb. No network, no AWS. Run: python run_tests.py"""
import io
import json
import os
import sys
import types
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
STORE = {}


class S3:
    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(STORE[Key]).encode())}

    def put_object(self, Bucket, Key, Body, **kw):
        STORE[Key] = json.loads(Body)


sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: S3())
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "")
import lambda_function as L  # noqa: E402

NOW = datetime.now(timezone.utc)
TODAY = NOW.date()


def day(n):
    return (TODAY + timedelta(days=n)).isoformat()


def words(iso):
    d = datetime.strptime(iso, "%Y-%m-%d")
    return "%s %d, %d" % (d.strftime("%B"), d.day, d.year)


def test_elections_are_read_as_a_choice():
    x = "Each share will be converted into the right to receive"
    live = [
        ", at the election of the holder and subject to the proration procedures described below, either (i) $5.00 in cash, without interest or (ii) 0.50 shares of Star's 10% Series A Preferred",
        ", at the election of the applicable Globalstar stockholder (as defined below) with respect to such share, either $90.00 in cash or",
        ", at the election of each FSRL shareholder, either $19.75 in cash or 0.94 of a share of Colony's common stock",
        ", at the option of each TYFG stockholder, one of the following: (i) 2.4589 shares of HBT common stock, (ii) cash"]
    for t in live:
        assert L.extract_consideration(x + t)["election"], t
    for t in (" $11.25 in cash, without interest, and 0.1442 shares of Repligen Common Stock",
              " 4.500 shares of Marvell Common Stock. No fractional shares will be issued"):
        assert not L.extract_consideration(x + t)["election"], t


def test_price_before_the_news():
    calls = []

    def close(sym, d):
        calls.append((sym, d))
        return 12.0
    ev = {"unaffected_basis": "filing", "unaffected_price": 26.64, "unaffected_date": "2026-07-28"}
    assert L.unaffected("SMTI", "2026-08-24", "", ev, close) == ("2026-07-28", 26.64) and not calls
    flat = "On July 20, 2026, the last trading day before the public announcement of the merger, the closing price"
    assert L.unaffected("X", "2026-08-24", flat, dict(ev, unaffected_basis="estimate"), close) == ("2026-07-20", 12.0)
    assert L.unaffected("X", "2026-08-24", "nothing here", None, close) == (None, None)
    assert L.unaffected("X", "2026-08-24", "nothing", dict(ev, unaffected_date="2024-01-02"), close) == (None, None)
    assert L.downside_if_broken(26.64, 33.39) == (-20.2, None)
    for u in (None, 15.89):
        v, why = L.downside_if_broken(u, 7.93)
        assert v is None and why


def test_days_to_close():
    now = datetime(2026, 12, 23, tzinfo=timezone.utc)
    ev = {"expected_close": "2027-06-30", "close_basis": "expected to close in the first half of 2027"}
    assert L.close_days(ev, 173, now) == (190, "filing")
    assert L.close_days(dict(ev, close_basis="estimate"), 173, now)[0] is None
    assert L.close_days(None, 21, now)[0] == 144 and L.close_days(None, 121, now)[0] is None


def test_whole_run():
    form = "converted into the right to receive "
    filing = {
        "cash": form + "$20.00 in cash, without interest. " + words(day(-60)) + ", the last trading day before the public announcement of the merger",
        "pick": form + ", at the election of the holder, either (i) $5.00 in cash, or (ii) 0.50 shares",
        "old": form + "$10.10 in cash"}
    STORE[L.FEED_KEY] = {"deals": [
        {"targetedSymbol": "AAA", "symbol": "B1", "transactionDate": day(-30), "acceptedDate": day(-30), "link": "cash"},
        {"targetedSymbol": "CCC", "symbol": "B2", "transactionDate": day(-40), "acceptedDate": day(-40), "link": "pick"},
        {"targetedSymbol": "DDD", "symbol": "B3", "transactionDate": day(-170), "acceptedDate": day(-170), "link": "old"}]}
    px = {"AAA": 19.0, "CCC": 4.4, "DDD": 10.0}
    L.fetch_sec = filing.get
    L.time.sleep = lambda s: None

    def fmp(path, params="", retries=2):
        sym = params.split("symbol=")[1].split("&")[0]
        if path == "quote":
            return [{"price": px[sym], "volume": 10, "marketCap": 1e9}]
        assert "to=" + day(-60) in params
        return [{"date": day(-61), "price": 14.0}, {"date": day(-60), "price": 14.25}]
    L.fmp = fmp
    assert L.lambda_handler({}, None)["statusCode"] == 200         # and without an event desk document
    out = STORE[L.OUT_KEY]
    a, d = out["all_priced"]
    assert (a["target"], a["unaffected_price"], a["downside_to_unaffected_pct"]) == ("AAA", 14.25, -25.0)
    assert a["est_close_days"] == 135 and a["reward_risk"] == round(100 / 19 / 25, 2)
    assert d["target"] == "DDD" and d["est_close_days"] is None and d["annualized_return_pct"] is None
    assert d["downside_to_unaffected_pct"] is None and d["downside_note"] and d["gross_spread_pct"] == 1.0
    u = out["unverified"][0]
    assert u["target"] == "CCC" and "prorated" in u["note"] and "gross_spread_pct" not in u


if __name__ == "__main__":
    n = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            n += 1
    print("%d tests passed" % n)
