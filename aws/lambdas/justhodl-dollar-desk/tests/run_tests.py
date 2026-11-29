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
    assert "why_blank" in cby["MEX"] and "why_blank" in cby["KEN"] and "flipped" in cby["SOM"]["why_blank"] and cby["LSO"]["ccy"] == "ZAR" and cby["LSO"]["how"] == "par" and "LSO" in by["ZAR"]["countries"] and "no quote in any bank" in cby["VEN"]["why_blank"] and cby["VEN"]["ccy"] == "VES"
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
    assert desk["version"] == "1.0.0" and desk["currency_documents"] == out["currency_documents"] == out["currency_documents_written"] == len(desk["currencies"])
    assert json.loads(FAKE.store["data/dollar-desk/JPY.json"])["ccy"] == "JPY" and json.loads(FAKE.store[L.STATE_KEY])["hashes"]["JPY"]
    assert FAKE.puts[-1] == L.DESK_KEY, "the desk is written last, after every document it points at"
    FAKE.puts.clear()
    again = L.lambda_handler({}, None)                                    # nothing new in the bank: no currency document is written again
    assert again["currency_documents_written"] == 0 and [k for k in FAKE.puts if k.startswith(L.CURRENCY_ROOT) and k != L.STATE_KEY] == []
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


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
