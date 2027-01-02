"""justhodl-dollar-desk offline tests: the readers, the rule, and whole runs against a made-up price bank.
No network, no AWS. Every close here is made up.

Run: python3 aws/lambdas/justhodl-dollar-desk/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import math
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path.insert(0, SRC)


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.puts.append(Key)


FAKE = FakeS3()
boto3 = types.ModuleType("boto3")
boto3.client = lambda *a, **k: FAKE
sys.modules["boto3"] = boto3

import gm_math as M            # noqa: E402
import dw_universe as U        # noqa: E402
import dw_catalog as C         # noqa: E402
import dw_dollar as X          # noqa: E402
import dw_monthly as Y         # noqa: E402
import dw_warehouse as W       # noqa: E402
import dw_desk as D            # noqa: E402

LAST = date(2026, 11, 27)                       # a Friday
NOW = datetime(2026, 11, 28, 23, 52, tzinfo=timezone.utc)


def weekdays(n, last=LAST):
    out, d = [], last
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out[::-1]


def path(n, per_month=0.0, base=1.0, wiggle=0.004, period=23.0, tail=None):
    """n weekday closes ending on LAST: a steady drift of `per_month` percent a month (21 sessions) and a small wave.
    `tail` = (sessions, per_month) changes the drift for the last sessions."""
    days, vals, level = weekdays(n), [], 0.0
    for i in range(n):
        rate = per_month
        if tail and i >= n - tail[0]:
            rate = tail[1]
        level += math.log(1.0 + rate / 100.0) / 21.0
        vals.append(base * math.exp(level) * (1.0 + wiggle * math.sin(i * 2 * math.pi / period)))
    return [(d.isoformat(), v) for d, v in zip(days, vals)]


def put_series(s3, sym, rows):
    body = gzip.compress(json.dumps({"symbol": sym, "rows": [{"date": d, "close": v, "symbol": sym} for d, v in rows]}).encode())
    s3.store[W.price_key(sym)] = body


DIRECT = {"EUR", "GBP", "AUD", "NZD"}          # quoted as dollars for one unit; every other currency as units for a dollar


def bank(s3, skip=(), only=None):
    """A whole made-up price bank: every currency the universe wants, with a few written to show one thing each."""
    s3.store.clear()
    s3.puts.clear()
    n = 420
    for ccy in sorted(U.currencies()):
        if ccy == "USD" or ccy in skip or (only and ccy not in only):
            continue
        k = sum(ord(ch) for ch in ccy)
        if ccy == "EUR":
            rows = path(1500, per_month=1.0, base=1.05)                         # +1% a month: up, short of the size
        elif ccy == "JPY":
            rows = path(n, per_month=-2.5, base=160.0)                           # units for a dollar falling: the yen gains 2.5% a month
        elif ccy == "TRY":
            rows = path(n, per_month=3.0, base=30.0)                             # units for a dollar rising 3% a month: the lira loses
        elif ccy == "AED":
            rows = [(d.isoformat(), 3.6725) for d in weekdays(n)]                # fixed to the dollar
        elif ccy == "CHF":
            rows = path(n, per_month=-2.5, base=0.9, tail=(21, 1.6))             # gained for months, lost the last month
        elif ccy == "KES":
            rows = path(n, base=130.0)[:-8]                                      # its last close is eight sessions behind
        elif ccy == "ETB":
            rows = path(n, base=150.0, wiggle=0.0)
            d, v = rows[-3]
            rows[-3] = (d, v * 1.04)                                             # one day on another source, taken back the next
        elif ccy == "GMD":
            rows = path(n, base=70.0, wiggle=0.0)
            for back in (40, 80, 120):                                           # three days on another source this year: a noisy quote
                d, v = rows[-back]
                rows[-back] = (d, v * 1.03)
            d, v = rows[-1]
            rows[-1] = (d, v * 0.95)                                             # and a jump on the last close, with no next one to confirm it
        elif ccy == "SOS":
            rows = path(n, base=570.0, wiggle=0.0)
            for back in range(20, 240, 20):                                      # eleven days on another source this year: not a market's quote
                d, v = rows[-back]
                rows[-back] = (d, v * 1.06)
        elif ccy == "VND":
            rows = path(n, per_month=0.3, base=25000.0)
            put_series(s3, "VNDUSD", [(d, 3.9e-05) for d, _ in rows])            # the rounded direction: never the one read
        elif ccy == "ARS":
            rows = path(1500, per_month=2.2, base=40.0)                          # six years of losing: a record low
        else:
            rows = path(n, per_month=((k % 7) - 3) * 0.5, base=1.0 + (k % 50), period=17.0 + (k % 11))
        sym = (ccy + "USD") if ccy in DIRECT else ("USD" + ccy)
        if ccy == "EUR":                                                         # the bank's Sunday stubs: never a session
            rows = rows + [((date.fromisoformat(d) + timedelta(days=2)).isoformat(), v * 1.5) for d, v in rows if date.fromisoformat(d).weekday() == 4][-30:]
        put_series(s3, sym, rows)
    put_series(s3, "XAUUSD", path(1500, per_month=-3.0, base=5000.0, wiggle=0.0))   # gold loses 3% a month
    put_series(s3, "GCUSD", path(1500, per_month=-3.0, base=5010.0, wiggle=0.0))


def build(**kw):
    bank(FAKE, **kw)
    return D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)


def test_weekend_stubs_are_not_sessions():
    doc = {"rows": [{"date": "2026-11-20", "close": 1.10}, {"date": "2026-11-21", "close": 9.0}, {"date": "2026-11-22", "close": 9.0}, {"date": "2026-11-23", "close": 1.11},
                    {"date": "bad", "close": 1.0}, {"date": "2026-11-24", "close": 0}, {"date": "2026-11-25", "close": None}]}
    assert W.weekday_series(doc) == [("2026-11-20", 1.10), ("2026-11-23", 1.11)]
    assert W.weekday_series(doc, invert=True)[0] == ("2026-11-20", 1.0 / 1.10)


def test_a_bad_print_is_dropped_and_a_real_move_is_kept():
    flip = [("2026-11-23", 100.0), ("2026-11-24", 103.0), ("2026-11-25", 100.1), ("2026-11-26", 100.2)]
    kept, dropped = W.despike(flip)
    assert dropped == ["2026-11-24"] and [d for d, _ in kept] == ["2026-11-23", "2026-11-25", "2026-11-26"]
    step = [("2026-11-23", 100.0), ("2026-11-24", 115.0), ("2026-11-25", 115.2), ("2026-11-26", 115.1)]      # a devaluation stays
    assert W.despike(step) == (step, [])
    last = [("2026-11-24", 100.0), ("2026-11-25", 100.0), ("2026-11-26", 108.0)]                                # the last close has no next one
    assert W.despike(last) == (last, [])
    small = [("2026-11-23", 100.0), ("2026-11-24", 101.0), ("2026-11-25", 100.0), ("2026-11-26", 100.0)]      # under 2%: an ordinary day
    assert W.despike(small) == (small, [])


def test_the_direction_with_more_digits_is_read():
    plain = {"VNDUSD": [("2026-11-26", 3.9e-05), ("2026-11-27", 3.9e-05)], "USDVND": [("2026-11-26", 25800.0), ("2026-11-27", 25825.0)],
             "EURUSD": [("2026-11-27", 1.0935)], "USDEUR": [("2026-11-27", 0.9145)], "USDJPY": [("2026-11-27", 159.5)], "AUDUSD": [("2026-11-27", 0.65)]}
    v = D.pick(plain, "VND")
    assert v["pair"] == "USDVND" and v["turned"] and abs(v["series"][-1][1] - 1 / 25825.0) < 1e-12
    assert D.pick(plain, "EUR")["pair"] == "EURUSD" and not D.pick(plain, "EUR")["turned"]
    assert D.pick(plain, "JPY")["pair"] == "USDJPY" and D.pick(plain, "AUD")["pair"] == "AUDUSD" and D.pick(plain, "XXX") is None


def test_the_rule():
    b = D.BANDS["usd"]
    assert D.state_of({"1M": 2.5, "3M": 5.0}, 110, 100, b)[0] == "PUMPING"
    assert D.state_of({"1M": 0.5, "3M": 4.0}, 110, 100, b)[0] == "PUMPING"            # the quarter alone carries it
    st, why = D.state_of({"1M": 2.5, "3M": 5.0}, 95, 100, b)
    assert st == "RISING" and "under its 50-day average" in why
    assert D.state_of({"1M": -2.5, "3M": -5.0}, 90, 100, b)[0] == "DUMPING"
    assert D.state_of({"1M": -2.5, "3M": -5.0}, 105, 100, b)[0] == "FALLING"
    assert D.state_of({"1M": 0.4, "3M": -1.2}, 100, 100, b)[0] == "STEADY"
    assert D.state_of({"1M": 1.5, "3M": 3.0}, 100, 99, b)[0] == "RISING"
    assert D.state_of({"1M": -1.5, "3M": -3.0}, 100, 101, b)[0] == "FALLING"
    assert D.state_of({"1M": -1.5, "3M": 5.0}, 100, 99, b)[0] == "MIXED"
    assert D.state_of({"1M": 1.0}, 100, 99, b) == (None, "under three months of closes: not rated")
    st, why = D.state_of({"1M": 0.0, "3M": -13.3}, 100, 101, b)                      # one step down two months ago, flat since: not down over both
    assert st == "FALLING" and "the size of a dump, but not down over both" in why
    st, why = D.state_of({"1M": 3.0, "3M": 0.0}, 100, 99, b)
    assert st == "RISING" and "the size of a pump, but not up over both" in why
    assert "short of 2% in a month or 4% in three" in D.state_of({"1M": -1.5, "3M": -3.0}, 100, 101, b)[1]
    g = D.BANDS["gold"]
    assert all(g[k] == 2 * b[k] for k in b), "gold's bands are twice a currency's"
    assert D.state_of({"1M": 2.5, "3M": 5.0}, 110, 100, g)[0] == "RISING" and D.state_of({"1M": 1.5, "3M": 3.0}, 110, 100, g)[0] == "STEADY"


def test_a_record_needs_five_years():
    six = [((LAST - timedelta(days=i)).isoformat(), 100.0 + i) for i in range(0, 6 * 366, 7)][::-1]       # falling for six years: the last is the lowest
    assert D.record(six) == "low"
    assert D.record(six[-100:]) is None
    assert D.record([(d, 1000.0 - v) for d, v in six]) == "high"
    mid = six[:-1] + [(six[-1][0], 500.0)]
    assert D.record(mid) is None
    assert D.record(six, width52=1.3) is None and D.record(six, width52=3.0) == "low", "the weak edge of a band is not a record"


def test_a_move_against_gold_is_measured_on_golds_days():
    gold = [("2026-11-23", 4000.0), ("2026-11-24", 4100.0), ("2026-11-25", 4200.0), ("2026-11-26", 4300.0), ("2026-11-27", 4400.0)]
    ccy = [("2026-11-20", 2.0), ("2026-11-24", 2.2), ("2026-11-26", 2.4)]                                      # no close on the 23rd, 25th or 27th
    got = W.in_gold(ccy, gold)
    assert got == [("2026-11-23", 2.0 / 4000.0), ("2026-11-24", 2.2 / 4100.0), ("2026-11-25", 2.2 / 4200.0), ("2026-11-26", 2.4 / 4300.0), ("2026-11-27", 2.4 / 4400.0)]
    assert W.in_gold([("2026-11-25", 2.0)], gold) == [("2026-11-25", 2.0 / 4200.0), ("2026-11-26", 2.0 / 4300.0), ("2026-11-27", 2.0 / 4400.0)]
    assert W.in_gold([("2026-10-01", 2.0)], gold) == [] and W.in_gold([], gold) == []                        # more than ten days old: no value


def test_the_dollar_index_is_ices_formula():
    plain = {"EURUSD": [("2026-11-27", 1.0935)], "USDJPY": [("2026-11-27", 159.566)], "GBPUSD": [("2026-11-27", 1.31)], "USDCAD": [("2026-11-27", 1.40)],
             "USDSEK": [("2026-11-27", 10.9)], "USDCHF": [("2026-11-27", 0.80)]}
    got, lacking = D.rebuild_dxy(plain)
    want = 50.14348112 * 1.0935 ** -0.576 * 159.566 ** 0.136 * 1.31 ** -0.119 * 1.40 ** 0.091 * 10.9 ** 0.042 * 0.80 ** 0.036
    assert lacking == [] and got[0][0] == "2026-11-27" and abs(got[0][1] - want) < 1e-9
    del plain["USDSEK"]
    assert D.rebuild_dxy(plain) == ([], ["USDSEK"])
    assert abs(sum(w for _, w in U.DXY["legs"] if w > 0) - sum(-w for _, w in U.DXY["legs"] if w < 0) + 0.39) < 1e-9      # 0.305 dollars-up legs, 0.695 the other way


def test_the_universe():
    isos = [c[0] for c in U.COUNTRIES]
    assert len(isos) == len(set(isos)) == 184
    assert all(c[3] in U.HOW and c[4] in U.REGIONS and c[2] in U.CURRENCY_NAME for c in U.COUNTRIES)
    uses = U.currencies()
    assert len(uses["EUR"]) == 23 and "BGR" in uses["EUR"] and "HRV" in uses["EUR"], "Bulgaria joined the euro on 2026-01-01"
    assert sorted(uses["USD"]) == ["ECU", "PAN", "PRI", "SLV", "TLS", "USA"]
    assert [c[0] for c in U.COUNTRIES if c[3] == "none"] == ["AGO", "AZE", "BLR", "ERI", "IRN", "KGZ", "MNG", "MRT", "PRK", "SLB", "SSD", "SUR", "SYR", "VEN", "VUT", "ZWE"]
    assert all(c[6] for c in U.COUNTRIES if c[0] in ("HKG", "SGP", "BHR", "MLT", "MUS")) and "XAUUSD" in U.pairs_wanted() and "USDTRY" in U.pairs_wanted() and "TRYUSD" in U.pairs_wanted()
    assert not any(ccy in uses for ccy in ("AOA", "AZN", "VES", "LSL")) and "LSO" in uses["ZAR"] and "USDLSL" not in U.pairs_wanted()


def test_a_whole_run():
    out = build(skip=("MXN",))
    desk, docs = out["desk"], out["currencies"]
    json.dumps(desk, allow_nan=False), json.dumps(docs, allow_nan=False)
    by = {x["ccy"]: x for x in desk["currencies"]}
    assert desk["schema"] == "dollar-desk.v1" and desk["as_of"] == {"currencies": "2026-11-27", "gold": "2026-11-27"} and desk["windows"] == list(M.WINDOWS)
    # the euro: +1% a month is up but short of the size; its Sunday stubs (half as high again) were never read
    e = by["EUR"]
    assert e["pair"] == "EURUSD" and not e["turned"] and e["usd"]["state"] == "RISING" and 0.6 < e["usd"]["chg"]["1M"] < 1.6 and abs(e["usd"]["chg"]["1D"]) < 1.0
    assert len(e["countries"]) == 23 and e["date"] == "2026-11-27"
    # the yen gains 2.5% a month against the dollar: pumping.  The lira loses 3% a month: dumping.
    assert by["JPY"]["turned"] and by["JPY"]["usd"]["state"] == "PUMPING" and by["JPY"]["usd"]["chg"]["3M"] > 6
    assert by["TRY"]["usd"]["state"] == "DUMPING" and by["TRY"]["usd"]["chg"]["1M"] < -2 and by["TRY"]["usd"]["above50"] is False
    assert abs(by["JPY"]["per_usd"] * by["JPY"]["usd_per"] - 1.0) < 1e-5 and by["JPY"]["quote"] == by["JPY"]["per_usd"]
    # the dirham never moved: fixed, read as holding steady
    a = by["AED"]["usd"]
    assert a["state"] == "STEADY" and a["fixed"] and a["flat_days"] == 260 and "unchanged on 260" in a["why"]
    # the franc gained for months and lost the last one: mixed
    assert by["CHF"]["usd"]["state"] == "MIXED" and by["CHF"]["usd"]["chg"]["1M"] < 0 < by["CHF"]["usd"]["chg"]["3M"]
    # the dong is read from the side that moves
    assert by["VND"]["pair"] == "USDVND" and by["VND"]["usd"]["flat_days"] < 30
    # the birr's one day on another source is gone, and said
    assert by["ETB"]["bad_prints_dropped"] and abs(by["ETB"]["usd"]["chg"]["1W"]) < 0.5 and any("ETB" in n for n in desk["notes"])
    # the dalasi: three bad prints this year make it a noisy quote, so the jump on its last close waits for the next one
    gm = by["GMD"]
    assert len(gm["bad_prints_dropped"]) == 3 and gm["held_back"][0] == "2026-11-27" and gm["held_back"][1] > 5.0 and gm["date"] == "2026-11-26" and abs(gm["usd"]["chg"]["1D"]) < 0.5
    assert any("held back" in n and "GMD" in n for n in desk["notes"]) and "held_back" not in by["ETB"], "one bad print does not make a quote noisy"
    # against gold = against the dollar carried by the dollar's own move against gold, window by window
    for k in ("EUR", "JPY", "TRY", "GMD", "ETB"):
        for w in ("1W", "1M", "3M", "1Y"):
            chained = ((1 + by[k]["usd"]["chg"][w] / 100.0) * (1 + by["USD"]["gold"]["chg"][w] / 100.0) - 1) * 100.0
            assert abs(chained - by[k]["gold"]["chg"][w]) < 0.06, (k, w, chained, by[k]["gold"]["chg"][w])
    # the peso at its lowest in six years of closes
    assert by["ARS"]["usd"]["record"] == "low" and by["ARS"]["history_from"] < "2021-06"
    # left out, with the reason; blank, with the reason
    out_by = {x["ccy"]: x["why"] for x in desk["left_out"]}
    assert "no pair" in out_by["MXN"] and "behind the newest" in out_by["KES"] and "MXN" not in by and "KES" not in by
    assert "flipped between two levels 11 times" in out_by["SOS"] and "SOS" not in by and "is not used at all" in desk["rules"]["bad_prints"]
    cby = {c["iso3"]: c for c in desk["countries"]}
    assert "why_blank" in cby["MEX"] and "why_blank" in cby["KEN"] and "flipped" in cby["SOM"]["why_blank"] and cby["LSO"]["ccy"] == "ZAR" and cby["LSO"]["how"] == "par" and "LSO" in by["ZAR"]["countries"] and "no quote in any price bank" in cby["VEN"]["why_blank"] and cby["VEN"]["ccy"] == "VES"
    assert cby["DEU"]["ccy"] == "EUR" and cby["DEU"]["how"] == "euro" and cby["ECU"]["how"] == "uses" and cby["ECU"]["ccy"] == "USD" and cby["BTN"]["how"] == "par" and "at par" in cby["BTN"]["note"]
    assert cby["HKG"]["dot"] == [114.17, 22.32] and "dot" not in cby["DEU"]
    assert desk["counts"]["countries"] == 184 and desk["counts"]["countries_blank"] == 19 and desk["counts"]["countries_with_a_quote"] == 165 and len(desk["blank"]) == 19
    # gold loses 3% a month: the dollar pumps against gold, and so does a currency fixed to it; the lira, losing as fast, holds steady
    u = by["USD"]
    assert u["is_dollar"] and u["gold"]["state"] == "PUMPING" and u["gold"]["chg"]["3M"] > 8 and u["gold"]["px"] == desk["gold"]["spot"]["last"]
    assert by["AED"]["gold"]["state"] == "PUMPING" and abs(by["AED"]["gold"]["chg"]["1M"] - u["gold"]["chg"]["1M"]) < 0.01
    assert by["TRY"]["gold"]["state"] == "STEADY" and abs(by["TRY"]["gold"]["chg"]["1M"]) < 1.0
    assert abs(by["TRY"]["gold"]["px"] - desk["gold"]["spot"]["last"] * by["TRY"]["per_usd"]) / by["TRY"]["gold"]["px"] < 1e-5, "gold in lira = gold in dollars times lira for a dollar"
    assert desk["gold"]["spot"]["state"] == "DUMPING" and desk["gold"]["future"]["sym"] == "GCUSD" and desk["gold"]["spot"]["chg"]["1M"] < -2.5
    # the dollar: the index on the bank's closes, and the median currency turned over
    legs = desk["dollar"]["dxy"]["legs"]
    want = 50.14348112 * legs["EURUSD"] ** -0.576 * legs["USDJPY"] ** 0.136 * legs["GBPUSD"] ** -0.119 * legs["USDCAD"] ** 0.091 * legs["USDSEK"] ** 0.042 * legs["USDCHF"] ** 0.036
    assert abs(desk["dollar"]["dxy"]["last"] / want - 1.0) < 1e-4 and u["usd"]["index"] == desk["dollar"]["dxy"]["last"] and u["pair"] == "DXY"
    assert desk["dollar"]["against_all"]["1M"] == round(-desk["breadth"]["usd"]["1M"]["median"], 2)
    # the lists hold every rated currency once, the dollar only against gold
    for layer in ("usd", "gold"):
        listed = [c for v in desk["lists"][layer].values() for c in v]
        assert len(listed) == len(set(listed)) and ("USD" in listed) == (layer == "gold")
        assert sum(desk["counts"]["states"][layer]["currencies"].values()) == len(listed)
        b = desk["breadth"][layer]["1M"]
        assert b["up"] + b["down"] + b["flat"] == b["n"] == len(desk["currencies"]) - (1 if layer == "usd" else 0)
    assert desk["lists"]["usd"]["pumping"][0] == max((x for x in desk["currencies"] if x.get("usd") and x["usd"]["state"] == "PUMPING" and not x.get("is_dollar")), key=lambda x: x["usd"]["chg"]["1M"])["ccy"]
    # a currency's own document
    j = docs["JPY"]
    assert j["schema"] == "dollar-desk-currency.v1" and j["pair"] == "USDJPY" and j["as_of"] == "2026-11-27" and len(j["daily"]["d"]) == len(j["daily"]["usd_per"]) == len(j["daily"]["oz_per"]) == 420
    assert abs(j["daily"]["usd_per"][-1] - by["JPY"]["usd_per"]) < 1e-9 and j["monthly"]["d"][-1] == "2026-11-27" and [c["iso3"] for c in j["countries"]] == ["JPN"]
    assert len(docs["EUR"]["daily"]["d"]) < 800 and len(docs["EUR"]["monthly"]["d"]) > 60 and set(docs) == set(by)
    assert abs(j["daily"]["oz_per"][-1] / 1e6 * desk["gold"]["spot"]["last"] / by["JPY"]["usd_per"] - 1.0) < 1e-4, "ounces for a yen times dollars an ounce = dollars for a yen"
    assert all(v is not None for v in j["daily"]["oz_per"]) and all(v is not None for v in docs["EUR"]["monthly"]["oz_per"][-60:]), "no hole in a line against gold"
    us = docs["USD"]
    assert abs(us["daily"]["oz_per"][-1] / 1e6 * desk["gold"]["spot"]["last"] - 1.0) < 1e-4 and abs(us["daily"]["usd_per"][-1] - desk["dollar"]["dxy"]["last"]) < 1e-3, "the dollar's own document: the index, and ounces for a dollar"
    assert D.gold_on(["2026-11-21", "2026-11-23", "2026-12-20"], [("2026-11-20", 4000.0), ("2026-11-23", 4100.0)]) == {"2026-11-21": 4000.0, "2026-11-23": 4100.0}
    for key in ("measure", "windows", "sessions", "pumping", "steady", "between", "gold_bands", "gold_days", "fixed", "bad_prints", "dollar", "shared", "blank"):
        assert desk["rules"][key]
    assert "2% in the month or 4% in the three" in desk["rules"]["pumping"] and "4% / 8%" in desk["rules"]["gold_bands"]


def test_no_gold_no_desk():
    bank(FAKE)
    del FAKE.store[W.price_key("XAUUSD")]
    try:
        D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)
    except RuntimeError as exc:
        assert "gold" in str(exc)
    else:
        raise AssertionError("a desk was built without gold")


def test_the_handler():
    import lambda_function as L
    bank(FAKE)
    before = set(FAKE.store)
    out = L.lambda_handler({"dry_run": True}, None)
    assert out["dry_run"] and set(FAKE.store) == before and FAKE.puts == [] and out["currencies"] >= 120 and out["bytes"]["desk"] > 50000
    out = L.lambda_handler({}, None)
    desk = json.loads(FAKE.store[L.DESK_KEY])
    assert desk["version"] == "1.2.0" and desk["currency_documents"] == out["currency_documents"] == out["currency_documents_written"] == len(desk["currencies"])
    assert json.loads(FAKE.store["data/dollar-desk/JPY.json"])["ccy"] == "JPY" and json.loads(FAKE.store[L.STATE_KEY])["hashes"]["JPY"]
    assert FAKE.puts[-1] == L.DESK_KEY, "the desk is written last, after every document it points at"
    FAKE.puts.clear()
    again = L.lambda_handler({}, None)                                    # nothing new in the bank: no currency document is written again
    assert again["currency_documents_written"] == 0 and [k for k in FAKE.puts if k.startswith(L.CURRENCY_ROOT) and k not in (L.STATE_KEY, X.STATE_KEY)] == []
    bank(FAKE, only={"EUR", "JPY", "GBP", "CAD", "SEK", "CHF", "TRY"})    # a bank read thin publishes nothing
    FAKE.puts.clear()
    try:
        L.lambda_handler({}, None)
    except RuntimeError as exc:
        assert "nothing is published" in str(exc) and FAKE.puts == []
    else:
        raise AssertionError("a thin desk was published")


def test_nothing_that_should_not_be_published():
    out = build()
    text = json.dumps(out["desk"]) + json.dumps(out["currencies"]["EUR"])
    for word in ('"isin', '"cusip', "api_key", "apikey", "\x40"):
        assert word not in text.lower(), word


# ------------------------------------------------------------------------------------------ 1.1.0: the indexes and the shortage
ASKED = []


def fake_series(sid, last=LAST):
    """A made-up answer of the resolver: the six rates daily, everything else monthly; a Dallas state series ended in 2023."""
    if sid.startswith("DEX") or sid.startswith("DTWEX"):
        days = weekdays(400, last - timedelta(days=7))
        base = {"DEXUSEU": 1.10, "DEXJPUS": 150.0, "DEXUSUK": 1.30, "DEXCAUS": 1.40, "DEXSDUS": 10.5, "DEXSZUS": 0.90}.get(sid, 120.0)
        return [[d.isoformat(), round(base * (1 + 0.0004 * i + 0.003 * math.sin(i / 9.0)), 6)] for i, d in enumerate(days)]
    end = date(2023, 6, 1) if sid.endswith("MFRBDAL") else date(2026, 10, 1)
    out, y, m = [], end.year, end.month
    for i in range(80):
        out.append([date(y, m, 1).isoformat(), round(100.0 + 0.2 * (80 - i) + (len(sid) % 5), 4)])
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    return out[::-1]


def fake_fetch(url):
    sid = url.split("fred%3A")[-1]
    ASKED.append(sid)
    if sid == "RBUSBIS":
        raise TimeoutError("refused")
    return {"obs": fake_series(sid), "source": "warehouse:made-up"}


X.ask = fake_fetch                 # no test may reach the network
X.PAUSE = 0.0                      # nor wait between two made-up answers


def dollar_docs(s3):
    """The three documents the new part reads beside the resolver, all made up."""
    days = [d.isoformat() for d in weekdays(300)]
    measures, series = {}, {}
    for i, mid in enumerate(["AUX_EURUSD", "AUX_FX_EA", "AUX_FX_NONEA", "FED_SWAPS", "FED_FIMA", "FED_CUSTODY_UST", "FED_FOREIGN_RRP", "USD_TED", "USD_DXY"]):
        vals = [round(10.0 * (i + 1) + 0.01 * k, 4) for k in range(len(days))]
        series[mid] = {"d": days, "v": vals}
        measures[mid] = {"id": mid, "label": "label of " + mid, "short": "short " + mid, "unit": "idx", "part": "price" if mid.startswith("USD") else "backstop", "worse": "higher", "value": vals[-1], "date": days[-1],
                         "status": "current", "change": {"1w": 0.05, "1m": 0.2, "3m": 0.6, "12m": 2.5}, "pctile": 50.0, "high": [99.0, "2008-12-17"], "low": [1.0, "2014-01-01"], "spark": vals, "spark_from": days[0],
                         "peaks": {"gfc2008": {"hi": [1, "x"]}}, "tops": [[1, "x"]], "evidence": {"key": "data/evidence/x"}}
    s3.store[X.SHORTAGE_KEY] = json.dumps({"version": "1.1.0", "generated_at": "2026-11-28T07:13:00+00:00", "order": list(measures), "ecb": ["AUX_EURUSD", "AUX_FX_EA", "AUX_FX_NONEA"],
                                           "parts": [{"id": "backstop", "name": "Dollars lent by central banks", "ids": ["FED_SWAPS", "FED_FIMA", "AUX_FX_EA"]}, {"id": "price", "name": "The price of the dollar", "ids": ["USD_DXY", "AUX_EURUSD"]}],
                                           "measures": measures, "series": series}).encode()

    def op(who, settle, matures, amount, kind=X.DOLLAR_SWAP, ccy="USD", trade=None):
        return {"operationType": kind, "counterparty": who, "currency": ccy, "tradeDate": trade or settle, "settlementDate": settle, "maturityDate": matures, "termInDays": 7, "amount": amount, "interestRate": 4.13, "isSmallValue": ""}
    rows = [
        op("European Central Bank", "2020-03-19", "2020-03-26", 100e9), op("European Central Bank", "2020-03-26", "2020-04-02", 80e9),      # a roll: 100 leaves the day 80 arrives
        op("European Central Bank", "2020-03-24", "2020-06-16", 30e9),
        op("European Central Bank", "2026-11-27", "2026-12-03", 117e6, trade="2026-11-25"), op("Swiss National Bank", "2026-11-27", "2026-12-03", 1e6, trade="2026-11-25"),
        op("Bank of Japan", "2020-04-01", "2020-06-24", 200e9), op("Bank of Japan", "2026-11-13", "2026-11-20", 2e6),
        op("Bank of Japan", "2020-05-01", "2020-05-08", 5e9, kind="Non-U.S. Dollar Liquidity Swap", ccy="JPY"),
        op("Bank of Nowhere", "2021-01-04", "2021-01-11", 3e6),
    ]
    s3.store[X.SWAPS_KEY] = gzip.compress(json.dumps({"rows": rows, "refreshed_at": "2026-11-28T05:22:43+00:00", "earliest": "2020-03-19", "latest": "2026-11-25"}).encode())
    s3.store[X.HOLDERS_KEY] = json.dumps({"observation_date": "2026-09-01", "generated_at": "2026-11-28T21:45:10+00:00", "total_foreign_holdings": {"current_b": 9241.2, "3mo_change_b": -57.2, "yoy_change_b": 300.0, "yoy_pct": 3.4},
                                          "top_holders": [{"country": "United Kingdom", "current_b": 863.1, "3mo_change_b": 5.0, "yoy_change_b": 80.0, "yoy_pct": 10.2, "as_of": "2026-09-01"},
                                                          {"country": "Japan", "current_b": 1063.1, "3mo_change_b": -53.5, "yoy_change_b": -126.1, "yoy_pct": -10.6, "as_of": "2026-09-01"},
                                                          {"country": "Atlantis", "current_b": 12.0, "3mo_change_b": 0.1, "yoy_change_b": 1.0, "yoy_pct": 9.0, "as_of": "2026-09-01"}]}).encode()


def test_the_cards_arithmetic():
    assert X.months_back(date(2026, 3, 31), 1) == date(2026, 2, 28) and X.months_back(date(2026, 12, 31), 3) == date(2026, 9, 30)
    assert X.months_back(date(2024, 2, 29), 12) == date(2023, 2, 28) and X.months_back(date(2026, 1, 15), 1) == date(2025, 12, 15) and X.months_back(date(2026, 5, 20), 12) == date(2025, 5, 20)
    obs = [(d.isoformat(), 100.0 + i) for i, d in enumerate(weekdays(300))]                       # +1 each session, last 399 on Friday 27 Nov 2026
    c = X.card(obs)
    by = dict(obs)
    assert c["last"] == 399.0 and c["date"] == "2026-11-27" and c["spacing"] == 1
    assert abs(c["chg"]["D"] - (399 / by["2026-11-26"] - 1) * 100) < 1e-9 and abs(c["chg"]["W"] - (399 / by["2026-11-20"] - 1) * 100) < 1e-9
    assert abs(c["chg"]["M"] - (399 / by["2026-10-27"] - 1) * 100) < 1e-9 and abs(c["chg"]["Q"] - (399 / by["2026-08-27"] - 1) * 100) < 1e-9
    assert abs(c["chg"]["Y"] - (399 / by["2025-11-27"] - 1) * 100) < 1e-9
    monthly = [("2026-%02d-01" % m, 50.0 + m) for m in range(1, 11)]
    c = X.card(monthly)                                                                            # a month back from 1 Oct is 1 Sep; a week back has no print within five days
    assert c["chg"]["W"] is None and abs(c["chg"]["M"] - (60 / 59.0 - 1) * 100) < 1e-9 and abs(c["chg"]["Q"] - (60 / 57.0 - 1) * 100) < 1e-9 and c["chg"]["Y"] is None and c["spacing"] in (30, 31)
    assert X.card([("2026-01-01", -4.0), ("2026-02-01", -2.0)])["chg"]["M"] == 50.0, "a change is over the size of the earlier print, as the card has it"
    assert X.card([("2026-01-01", 0.0), ("2026-02-01", 2.0)])["chg"]["M"] is None
    assert X.clean({"d": ["2026-01-02", "2026-01-01", "x"], "v": [2, "1.5", 3]}) == [("2026-01-01", 1.5), ("2026-01-02", 2.0)] and X.clean([["2026-01-01", None], ["2026-01-02", ""], ["2026-01-03", "."]]) == []
    long = [((date(2020, 1, 1) + timedelta(days=i)).isoformat(), float(i)) for i in range(2000)]
    kept = X.keep(long)
    assert kept[-1] == long[-1] and (date.fromisoformat(kept[-1][0]) - date.fromisoformat(kept[0][0])).days == X.KEEP_DAYS and X.card(kept)["chg"] == X.card(long)["chg"]
    assert len(X.keep([("19%02d-01-01" % y, 1.0) for y in range(10, 99)])) == X.SPARK, "an annual series keeps its last sixty prints"


def test_the_desks_dxy_is_ices_formula_on_freds_rates():
    legs = {sid: [(d, v) for d, v in fake_series(sid)] for sid, _ in X.CALC_DXY[1]}
    legs["DEXSZUS"] = legs["DEXSZUS"][:-1]                                                         # the franc did not print on the last day: no value that day
    got = X.dxy_from(legs)
    d, v = got[-1]
    assert d == legs["DEXSZUS"][-1][0] and len(got) == len(legs["DEXSZUS"])
    want = 50.14348112
    for sid, power in X.CALC_DXY[1]:
        want *= dict(legs[sid])[d] ** power
    assert abs(v - want) < 1e-9 and [p for _, p in X.CALC_DXY[1]] == [p for _, p in U.DXY["legs"]] and X.CALC_DXY[0] == U.DXY["scale"]


def test_a_series_is_asked_once_a_day_and_an_ended_one_once_a_week():
    now = NOW
    fresh = {"read_at": (now - timedelta(hours=19)).isoformat(), "obs": [["2026-11-20", 1.0]], "spacing": 1}
    assert not X.due(fresh, now) and X.due(dict(fresh, read_at=(now - timedelta(hours=21)).isoformat()), now) and X.due(None, now) and X.due({"read_at": now.isoformat(), "obs": []}, now)
    gone = {"read_at": (now - timedelta(days=3)).isoformat(), "obs": [["2023-06-01", 1.0]], "spacing": 30}
    assert not X.due(gone, now) and X.due(dict(gone, read_at=(now - timedelta(days=8)).isoformat()), now)
    annual = {"read_at": (now - timedelta(days=2)).isoformat(), "obs": [["2025-01-01", 1.0]], "spacing": 365}
    assert X.due(annual, now), "an annual series two years from its date is still printed: it is asked for daily"
    assert X.ended("2023-06-01", 30, now.date()) and not X.ended("2025-01-01", 365, now.date()) and not X.ended("2026-07-01", 92, now.date())


def test_the_catalog_and_the_baskets():
    ids = [sid for _, items in C.CATALOG for sid, _, _ in items]
    assert len(C.CATALOG) == 9 and len(ids) == 103 == len(set(ids)) and len(X.fred_ids()) == 94 and ids[0] == "calc:dxy"
    assert all(sid in ids for sid in X.BASKET_OF) and all(sid in ids for sid in X.LEG_OF)
    b = X.baskets_block()
    assert abs(sum(m["w"] for m in b["broad"]["members"]) - 100.0) < 0.002 and len(b["broad"]["members"]) == 26 and len(b["afe"]["members"]) == 7 and len(b["eme"]["members"]) == 19
    assert abs(sum(m["w"] for m in b["afe"]["members"]) - 100.0) < 0.01 and abs(sum(m["w"] for m in b["eme"]["members"]) - 100.0) < 0.01
    assert [(m["ccy"], m["w"]) for m in b["dxy"]["members"]] == [(c, round(abs(p) * 100, 1)) for c, p in zip(["EUR", "JPY", "GBP", "CAD", "SEK", "CHF"], [p for _, p in U.DXY["legs"]])]
    euro = next(m for m in b["broad"]["members"] if m["ccy"] == "EUR")["iso"]
    assert "DEU" in euro and "FRA" in euro and "MNE" not in euro and "XKX" not in euro and len(euro) == 21, "the euro area, not everyone who uses the euro"
    assert all(m["iso"] for k in b for m in b[k]["members"]), "every member is a country on the map"
    assert next(m for m in b["oitp"]["members"] if m["ccy"] == "VES")["iso"] == ["VEN"] and "w" not in b["oitp"]["members"][0] and len(b["broad_goods"]["members"]) == 26
    assert abs(sum(m["w"] for m in b["g10"]["members"]) - 100.0) < 1e-9 and sum(m["w"] for m in b["g10"]["members"] if m["iso"][0] in ("DEU", "FRA", "ITA", "NLD", "BEL")) == 57.6
    assert set(X.BASKET_OF.values()) == set(b)


def test_swap_lines_add_up_by_central_bank():
    dollar_docs(FAKE)
    sw = X.swaps_block(json.loads(gzip.decompress(FAKE.store[X.SWAPS_KEY])), NOW.date())
    by = {x["bank"]: x for x in sw["banks"]}
    ecb, boj, snb = by["European Central Bank"], by["Bank of Japan"], by["Swiss National Bank"]
    assert ecb["now"] == 117e6 and snb["now"] == 1e6 and boj["now"] == 0 and sw["now"] == 118e6 and sw["drawing"] == 2 and sw["banks"][0] is ecb
    assert ecb["peak"] == {"usd": 130e9, "date": "2020-03-24"}, "a roll is not counted twice: 100 leaves on the day 80 arrives"
    assert boj["peak"]["usd"] == 200e9 and boj["ops"] == 2, "an operation in yen is not a dollar draw"
    assert ecb["ccy"] == "EUR" and "DEU" in ecb["iso"] and ecb["standing"] and boj["iso"] == ["JPN"] and ecb["last"]["traded"] == "2026-11-25" and ecb["live"][0]["matures"] == "2026-12-03"
    assert boj["year"] == {"ops": 1, "usd": 2e6, "largest": 2e6} and sw["as_of"] == "2026-11-25" and sw["operations"] == 8
    assert sw["unknown"] == ["Bank of Nowhere"] and by["Bank of Nowhere"]["iso"] == [] and not by["Bank of Nowhere"]["standing"]


def test_treasuries_by_country():
    dollar_docs(FAKE)
    h = X.holders_block(json.loads(FAKE.store[X.HOLDERS_KEY]))
    assert [x["name"] for x in h["rows"]] == ["Japan", "United Kingdom", "Atlantis"] and [x["iso3"] for x in h["rows"]] == ["JPN", "GBR", None] and h["unknown"] == ["Atlantis"]
    assert h["rows"][0]["pct_12m"] == -10.6 and h["as_of"] == "2026-09" and h["total"]["bn"] == 9241.2
    known = {c[0] for c in U.COUNTRIES}
    assert {v for v in X.HOLDER_ISO.values()} - known == {"CYM", "BMU"}, "only the two island centres have no place on the map"


def test_the_whole_dollar_part():
    bank(FAKE)
    dollar_docs(FAKE)
    del ASKED[:]
    desk = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    state, out = X.extend(desk, W.Store(FAKE, "b"), NOW, log=lambda *_: None, sleep=lambda s: None)
    f = desk["fred"]
    assert len(ASKED) == 94 == out["asked"] and state["schema"] == X.STATE_SCHEMA and len(state["fred"]) == 93 and f["cards"] == 103
    assert f["missing"] == ["RBUSBIS"] and f["series"]["RBUSBIS"]["missing"] and f["errors"] == {"RBUSBIS": "TimeoutError"} and any("RBUSBIS" in n for n in desk["notes"])
    broad = f["series"]["DTWEXBGS"]
    want = X.card([(d, v) for d, v in fake_series("DTWEXBGS")])
    assert broad["date"] == want["date"] and abs(broad["chg"]["Y"] - want["chg"]["Y"]) < 1e-4 and broad["basket"] == "broad" and not broad["ended"] and len(broad["spark"]) == 60
    assert f["series"]["DEXJPUS"]["ccy"] == "JPY" and f["series"]["RTWVDCA684NMFRBDAL"]["ended"] and f["series"]["RTWVDCA684NMFRBDAL"]["no_basket"] == "state" and f["series"]["NBUSBIS"]["no_basket"] == "BIS"
    assert f["series"]["CCRETT01USM661N"]["no_basket"] == "OECD" and f["series"]["TWEXBGSANL"]["basket"] == "broad"
    dxy = f["series"]["calc:dxy"]
    legs = {sid: [(d, v) for d, v in fake_series(sid)] for sid, _ in X.CALC_DXY[1]}
    assert abs(dxy["last"] - X.dxy_from(legs)[-1][1]) < 1e-3 and dxy["basket"] == "dxy" and dxy["title"].startswith("DXY")
    flow = f["series"]["flows:ecb-dollar/FED_SWAPS"]
    assert flow["date"] == LAST.isoformat() and flow["title"].startswith("Fed swap lines") and flow["n"] == 300 and f["series"]["flows:ecb-dollar/AUX_EURUSD"]["ccy"] == "EUR"
    assert [fam["name"] for fam in f["families"]] == [name for name, _ in C.CATALOG] and f["families"][6]["ended"] and not f["families"][0]["ended"]
    g = desk["shortage"]["gauges"]
    assert g["ecb"] == ["AUX_EURUSD", "AUX_FX_EA", "AUX_FX_NONEA"] and g["measures"]["AUX_FX_EA"]["label"] == "label of AUX_FX_EA" and len(g["measures"]["FED_SWAPS"]["spark"]) == 60
    assert "peaks" not in g["measures"]["FED_SWAPS"] and "evidence" not in g["measures"]["FED_SWAPS"] and "series" not in g and g["parts"][0]["ids"] == ["FED_SWAPS", "FED_FIMA", "AUX_FX_EA"]
    assert desk["shortage"]["swaps"]["now"] == 118e6 and len(desk["shortage"]["holders"]["rows"]) == 3 and set(desk["baskets"]) == set(X.BASKET_OF.values())
    assert sum(1 for s in desk["sources"] if s["key"] in (X.SHORTAGE_KEY, X.SWAPS_KEY, X.HOLDERS_KEY)) == 3
    # a second run inside the day asks for one series only: the one that was refused
    del ASKED[:]
    FAKE.store[X.STATE_KEY] = json.dumps(state).encode()
    desk2 = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    state2, out2 = X.extend(desk2, W.Store(FAKE, "b"), NOW + timedelta(hours=2), log=lambda *_: None, sleep=lambda s: None)
    assert ASKED == ["RBUSBIS"] and out2["asked"] == 1 and desk2["fred"]["series"]["DTWEXBGS"] == broad
    # a dry run asks for nothing and reads what is kept
    del ASKED[:]
    state3, out3 = X.extend(D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"], W.Store(FAKE, "b"), NOW + timedelta(days=3), asking=False, log=lambda *_: None)
    assert ASKED == [] and state3 is None and out3["asked"] == 0 and out3["cards_missing"] == 1
    # out of time: what was not asked for is said, nothing is invented
    del ASKED[:]
    del FAKE.store[X.STATE_KEY]
    desk4 = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    X.extend(desk4, W.Store(FAKE, "b"), NOW, budget_seconds=-1, log=lambda *_: None, sleep=lambda s: None)
    assert ASKED == [] and "time" in desk4["fred"]["errors"] and len(desk4["fred"]["missing"]) == 95 and desk4["fred"]["series"]["flows:ecb-dollar/FED_FIMA"]["last"]
    # nothing of the three documents: the blocks are left out and said so, the currencies stand
    bank(FAKE)
    desk5 = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    X.extend(desk5, W.Store(FAKE, "b"), NOW, asking=False, log=lambda *_: None)
    assert desk5["shortage"] == {} and len([n for n in desk5["notes"] if "could not be read this run" in n]) == 3 and desk5["counts"]["currencies"] >= 120 and desk5["baskets"]["dxy"]
    text = json.dumps(desk)
    for word in ('"isin', '"cusip', "api_key", "apikey", "\x40"):
        assert word not in text.lower(), word


def test_the_handler_keeps_what_it_read_and_survives_the_new_part():
    import lambda_function as L
    bank(FAKE)
    dollar_docs(FAKE)
    del ASKED[:]
    out = L.lambda_handler({"dry_run": True}, None)
    assert ASKED == [] and FAKE.puts == [] and out["dollar"]["asked"] == 0
    out = L.lambda_handler({}, None)
    desk = json.loads(FAKE.store[L.DESK_KEY])
    assert len(ASKED) == 94 and X.STATE_KEY in FAKE.puts and FAKE.puts[-1] == L.DESK_KEY and desk["fred"]["cards"] == 103 and out["dollar"]["swap_banks"] == 4 and desk["reads"] > 120
    assert json.loads(FAKE.store[X.STATE_KEY])["fred"]["DTWEXBGS"]["n"] == 400
    FAKE.puts.clear()
    L.lambda_handler({}, None)                                             # the same hour: only the refused series is asked for again
    assert ASKED[94:] == ["RBUSBIS"]
    real, X.extend = X.extend, lambda *a, **k: (_ for _ in ()).throw(ValueError("broken"))
    try:
        FAKE.puts.clear()
        out = L.lambda_handler({}, None)
    finally:
        X.extend = real
    desk = json.loads(FAKE.store[L.DESK_KEY])
    assert out["dollar"] == {"failed": "ValueError"} and FAKE.puts[-1] == L.DESK_KEY and "fred" not in desk and any("the currencies are not affected" in n for n in desk["notes"]) and desk["counts"]["currencies"] >= 120


# --------------------------------------------------------------- 1.2.0: the currencies no price bank quotes, from the BIS's month-ends
def periods(last, n):
    out, (y, m) = [], last
    for _ in range(n):
        out.append("%04d-%02d" % (y, m))
        y, m = (y, m - 1) if m > 1 else (y - 1, 12)
    return out[::-1]


def bis_bank(s3):
    """A made-up BIS bank: Belarus moving, Angola held, Azerbaijan fixed, Kyrgyzstan four months late, Iran and Venezuela long silent, Mauritania in its old code."""
    def area(ccy, last, n, value):
        d = periods(last, n)
        return {"ccy": ccy, "name": ccy, "E": {"d": d, "v": [round(value(i), 6) for i in range(n)]}, "A": {"d": d, "v": [round(value(i) * 1.001, 6) for i in range(n)]}}
    areas = {
        "BY": area("BYN", (2026, 10), 60, lambda i: 2.0 * (1.012 ** i)),                 # loses 1.2% a month, every month
        "AO": area("AOA", (2026, 9), 60, lambda i: 913.0 + (i % 3) * 0.2),
        "AZ": area("AZN", (2026, 8), 60, lambda i: 1.7),
        "KG": area("KGS", (2026, 7), 60, lambda i: 87.45),
        "SB": area("SBD", (2026, 9), 60, lambda i: 8.0 * (0.994 ** i)),                  # gains 0.6% a month
        "IR": area("IRR", (2024, 5), 60, lambda i: 42000.0),
        "VE": area("VEF", (2025, 11), 60, lambda i: 10.0 * (1.1 ** i)),
        "MR": area("MRO", (2026, 10), 60, lambda i: 396.0 + i),
        "XM": area("EUR", (2026, 10), 60, lambda i: 0.9),
    }
    del areas["SB"]["E"]["d"][-4], areas["SB"]["E"]["v"][-4]                             # one month-end the BIS never printed
    s3.store[Y.BANK_KEY] = gzip.compress(json.dumps({"schema": Y.BANK_SCHEMA, "generated_at": "2026-11-28T21:37:00+00:00", "newest": "2026-10", "areas": areas}).encode())


def test_a_month_is_measured_from_month_end_to_month_end():
    assert Y.month_end("2026-02") == "2026-02-28" and Y.month_end("2024-02") == "2024-02-29" and Y.shift("2026-01", 1) == "2025-12" and Y.shift("2026-10", 12) == "2025-10"
    assert Y.months_between("2026-07", "2026-11") == 4 and Y.said("2024-05") == "May 2024"
    worth = [(p, 100.0 + i) for i, p in enumerate(periods((2026, 10), 14))]              # 113 at the end, one more each month
    ch, anchors = Y.changes(worth)
    assert abs(ch["1M"] - (113 / 112.0 - 1) * 100) < 1e-9 and abs(ch["3M"] - (113 / 110.0 - 1) * 100) < 1e-9 and abs(ch["1Y"] - (113 / 101.0 - 1) * 100) < 1e-9
    assert abs(ch["YTD"] - (113 / 103.0 - 1) * 100) < 1e-9 and anchors["YTD"] == "2025-12" and anchors["1M"] == "2026-09" and "1D" not in ch and "1W" not in ch
    gap = [x for x in worth if x[0] != "2026-07"]
    assert "3M" not in Y.changes(gap)[0] and "1M" in Y.changes(gap)[0], "a month the BIS did not print is no anchor: nothing is carried forward"
    bands = D.BANDS["usd"]
    assert Y.state_of({"1M": 2.5, "3M": 5.0}, bands)[0] == "PUMPING" and Y.state_of({"1M": -2.5, "3M": -5.0}, bands)[0] == "DUMPING" and Y.state_of({"1M": 0.2, "3M": -0.4}, bands)[0] == "STEADY"
    assert Y.state_of({"1M": 1.5, "3M": 3.0}, bands)[0] == "RISING" and Y.state_of({"1M": 1.5, "3M": -3.0}, bands)[0] == "MIXED" and Y.state_of({"1M": 1.0}, bands)[0] is None
    assert "50-day" not in Y.state_of({"1M": 2.5, "3M": 5.0}, bands)[1] and Y.flat_months([1, 2, 2, 2]) == 2 and Y.flat_months([3, 2, 1]) == 0
    v = Y.view(worth, bands)
    assert v["date"] == "2026-10-31" and v["sigma"] is None and v["z1d"] is None and v["big_day"] is None and v["pos52"] == 100.0 and len(v["spark"]) == 14


def test_the_countries_without_a_quote_are_drawn_from_the_bis_or_say_why_not():
    bank(FAKE)
    before = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    none = [c for c in before["countries"] if c["how"] == "none"]
    assert len(none) == 16 and all("BIS exchange-rate bank was not read" in c["why_blank"] for c in none) and before["monthly"] is None and before["counts"]["countries_monthly"] == 0
    bis_bank(FAKE)
    out = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)
    desk, by = out["desk"], {x["ccy"]: x for x in out["desk"]["currencies"]}
    cby = {c["iso3"]: c for c in desk["countries"]}
    drawn = sorted(x["ccy"] for x in desk["currencies"] if x.get("monthly"))
    assert drawn == ["AOA", "AZN", "BYN", "KGS", "SBD"] and desk["counts"]["countries_monthly"] == 5 and desk["counts"]["currencies_monthly"] == 5
    assert desk["counts"]["countries_with_a_quote"] == before["counts"]["countries_with_a_quote"] + 5 and desk["counts"]["countries_blank"] == before["counts"]["countries_blank"] - 5
    assert desk["as_of"] == before["as_of"], "a month-end of September does not move the day the desk is as of"
    by_ = by["BYN"]
    assert cby["BLR"].get("monthly") and "why_blank" not in cby["BLR"] and by_["date"] == "2026-10-31" and by_["period"] == "2026-10" and by_["lag_months"] == 1 and by_["source"] == "BIS"
    assert abs(by_["usd"]["chg"]["1M"] - (1 / 1.012 - 1) * 100) < 0.01 and abs(by_["usd"]["chg"]["1Y"] - (1.012 ** -12 - 1) * 100) < 0.01 and "1W" not in by_["usd"]["chg"] and "1D" not in by_["usd"]["chg"]
    assert by_["usd"]["state"] == "FALLING" and not by_["usd"]["fixed"] and by_["per_usd"] == round(2.0 * 1.012 ** 59, 6 - 1) or abs(by_["per_usd"] - 2.0 * 1.012 ** 59) < 1e-3
    assert by_["gold"] and "1M" in by_["gold"]["chg"] and abs(by_["gold"]["px"] / (by_["per_usd"] * M.at_or_before(W.load(W.Store(FAKE, "b"), [U.GOLD_SPOT])[U.GOLD_SPOT], "2026-10-31")[1]) - 1) < 1e-4
    assert by["AZN"]["usd"]["state"] == "STEADY" and by["AZN"]["usd"]["fixed"] and "unchanged for 59 months" in by["AZN"]["usd"]["why"] and by["AZN"]["lag_months"] == 3
    assert by["AOA"]["usd"]["fixed"] and "whole range over the last twelve month-ends" in by["AOA"]["usd"]["why"] and by["KGS"]["lag_months"] == 4
    assert "3M" not in by["SBD"]["usd"]["chg"] and "1M" in by["SBD"]["usd"]["chg"] and by["SBD"]["usd"]["state"] is None, "the missing month-end is not filled in"
    # the long silent, the one in an old code and the ones the BIS never had stay blank, each with its reason
    assert "May 2024" in cby["IRN"]["why_blank"] and "42000" in cby["IRN"]["why_blank"] and "unchanged for 59 months" in cby["IRN"]["why_blank"] and "too old to draw" in cby["IRN"]["why_blank"]
    assert "November 2025" in cby["VEN"]["why_blank"] and "in the old VEF" in cby["VEN"]["why_blank"]
    assert "in the old MRO" in cby["MRT"]["why_blank"] and "not the currency in use" in cby["MRT"]["why_blank"]
    assert "the BIS publishes no rate for it" in cby["PRK"]["why_blank"] and "IRR" not in by and "MRU" not in by
    m = desk["monthly"]
    assert [x["ccy"] for x in m["drawn"]] == drawn and {x["ccy"] for x in m["stale"]} == {c["ccy"] for c in none} - set(drawn) and m["bank_newest"] == "2026-10" and "No day, no week" in m["rule"]
    assert desk["rules"]["monthly"] == m["rule"] and any(s["key"] == Y.BANK_KEY for s in desk["sources"]) and any("BYN (October 2026)" in n for n in desk["notes"])
    # a week has no monthly currency in it; a month has
    assert desk["breadth"]["usd"]["1W"]["n"] == before["breadth"]["usd"]["1W"]["n"] and desk["breadth"]["usd"]["1M"]["n"] == before["breadth"]["usd"]["1M"]["n"] + 5
    assert "AZN" in desk["lists"]["usd"]["steady"] and "BYN" in desk["lists"]["usd"]["falling"]
    doc = out["currencies"]["BYN"]
    assert doc["monthly_only"] and doc["daily"]["d"] == [] and len(doc["monthly"]["d"]) == 60 and doc["monthly"]["d"][-1] == "2026-10-31" and doc["version"] == "1.2.0" and doc["monthly"]["oz_per"][-1] is not None
    # a bank that cannot be read costs only these countries
    FAKE.store[Y.BANK_KEY] = b"not a document"
    broken = D.build(W.Store(FAKE, "b"), NOW, log=lambda *_: None)["desk"]
    assert broken["counts"]["currencies"] == before["counts"]["currencies"] and broken["counts"]["countries_monthly"] == 0 and all(c.get("why_blank") for c in broken["countries"] if c["how"] == "none")
    assert set(U.BIS) == {c[2] for c in U.COUNTRIES if c[3] == "none"}


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
