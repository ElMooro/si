"""Tests of the risk switch. Made-up closes only; no network, no bucket."""
import io
import json
import math
import os
import random
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import ro_build as B  # noqa: E402
import ro_core as C  # noqa: E402
import ro_crisis as K  # noqa: E402
import ro_metrics as M  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def sessions(a="1985-01-02", b="2026-12-30"):
    d, z, out = date.fromisoformat(a), date.fromisoformat(b), []
    while d <= z:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


DAYS = sessions()


def world(seed=5):
    """one hidden mood drives all of them, so that votes agree often enough for a call"""
    rnd, mood, moods = random.Random(seed), 0.0, []
    for _ in DAYS:
        mood = .994 * mood + rnd.gauss(0, .11)
        moods.append(mood)

    def price(k, vol=.01, a=100.0):
        r, p, out = random.Random(k), math.log(a), []
        for d, m in zip(DAYS, moods):
            p += .0002 + .0012 * m * (1 if hash_(k) % 5 else -1) + r.gauss(0, vol)
            out.append((d, math.exp(p)))
        return out

    def level(k, base, amp, lo):
        r, e, out = random.Random(k), 0.0, []
        for d, m in zip(DAYS, moods):
            e = .97 * e + r.gauss(0, .1)
            out.append((d, max(lo, base - amp * m + amp * e)))
        return out

    def get(name):
        kind, sid = name.split(":", 1)
        if kind == "own":
            return {"a200": lambda: [(d, min(98.0, max(2.0, 100 - v))) for d, v in level("a200", 45, 15, 0)], "a50": lambda: [(d, min(98.0, max(2.0, 100 - v))) for d, v in level("a50", 45, 18, 0)],
                    "nhnl": lambda: [(d, 5 - v) for d, v in level("nh", 5, 4, -30)], "ad": lambda: [(d, .05 - v / 100) for d, v in level("ad", 5, 6, -90)], "hibeta": lambda: [(d, 2 - v) for d, v in level("hb", 2, 3, -40)],
                    "vpl": lambda: price("vpl"), "jp2": lambda: [(d, 5 - v) for d, v in level("jp2", 4, .6, .1)], **{"fx" + c: (lambda c=c: price("fx" + c, .006)) for c in ("CLP", "HKD", "SEK", "DKK", "CHF", "NZD")},
                    "vrp": lambda: level("vrp", 30, 20, -200)[2000:], "ciss": lambda: level("ciss", .2, .05, .01), "ofr": lambda: level("ofr", 1, 1, -4)[3700:], "em": lambda: price("em")[2400:]}[sid]()
        if kind == "fred" and not sid.endswith("TRIV") and sid not in ("DCOILWTICO", "WALCL", "DEXUSUK", "DEXCAUS"):
            up = sid in ("DGS2", "DGS10", "DTB3", "T10YIE", "T10Y3M")
            return [(d, (8 - v if up else v)) for d, v in level(sid, 4, .6, .1)]
        if sid in ("^VIX", "^MOVE", "^VVIX", "^SKEW"):
            return level(sid, 20, 5, 9)
        x = price(sid)
        return x[8000:] if sid == "ETHUSD" else x[7000:] if sid == "BTCUSD" else x
    seen = {}
    return lambda n: seen.setdefault(n, None) or seen.__setitem__(n, get(n)) or seen[n]


def hash_(s):
    return sum(map(ord, s))


@test
def a_number_counts_only_from_the_day_it_was_out():
    days = ["2026-12-28", "2026-12-29", "2026-12-30"]
    assert C.align([("2026-12-28", 1.0), ("2026-12-29", 2.0)], days) == [1.0, 2.0, 2.0]
    assert C.align([("2026-12-28", 1.0), ("2026-12-29", 2.0)], days, 1) == [None, 1.0, 2.0]
    assert C.align([("2020-01-01", 1.0)], ["2020-01-01"] + days, 0, 2) == [1.0, 1.0, 1.0, None]      # and not for ever
    assert C.align([], days) == [None] * 3


@test
def averages_need_nine_tenths_of_their_days():
    assert C.mean([1.0, 2.0, None, 4.0], 2, 2) == [None, 1.5, None, None]
    x = [float(i) for i in range(300)]
    m = C.mean(x, 200)
    assert m[178] is None and m[179] == sum(x[:180]) / 180 and abs(m[299] - sum(x[100:300]) / 200) < 1e-9
    assert C.median([3.0, None, 1.0, 2.0], 3, 2) == [None, None, 2.0, 1.5]
    assert C.spread([1.0, 2.0, 3.0], 3)[2] == 1.0


@test
def the_call_holds_until_the_other_side_is_clear():
    assert C.switch([None, .1, -.1, -.3, -.31, 0, .3, .31, 0]) == [None, 1, 1, 1, 0, 0, 0, 1, 1]
    assert C.needed(22) == (15, 7) and C.needed(28) == (19, 9)
    # 15 of 22 on is 0.36, 14 is 0.27
    assert C.switch([-1.0] + [(2 * 14 - 22) / 22, (2 * 15 - 22) / 22]) == [0, 0, 1]
    assert B.more(-3, 22, 0) == 5 and B.more(8, 22, 1) == 8 and B.more(6, 22, 0) == 1
    assert B.near([0, -1, -1, -1, -1, -1], -3, 22, 0) == 6 and B.near([-1] * 5, -3, 22, 0) == 5 and B.near([-1], -3, 22, 0) is None and B.near([1] * 9, 8, 22, 1) == 8


@test
def one_metric_one_vote():
    assert C.score([[1, 1], [1, -1], [-1, None], [1, 0]]) == [.5, 0]
    assert C.score([[1], [None], [1]]) == [None]
    assert M.votes([5.0, 3.0, 4.0, None], [4.0, 4.0, 4.0, 4.0], "above") == [1, -1, 0, None] and M.votes([5.0], [4.0], "below") == [-1]


@test
def stretches_meet_and_cover_every_day():
    s = [None, 1, 1, 0, 0, 0, 1]
    assert C.spells(s, ["2000-01-0%d" % i for i in range(1, 8)], "2000-01-01") == [(1, 2, 1), (3, 5, 0), (6, 6, 1)]


@test
def the_record_counts_falls_and_luck():
    n = 400
    low = [-.10 if i % 100 < 20 else -.01 for i in range(n)]
    good, ret = [i % 100 >= 20 for i in range(n)], [.01] * n
    o = C.odds(good, list(range(n)), ret, low)
    assert o["fall_on"] == 0 and o["fall_off"] == 100 and o["fall_all"] == 20 and o["luck"] < 2, o
    rnd = random.Random(3)
    bad = [rnd.random() < .5 for _ in range(n)]
    assert C.odds(bad, list(range(n)), ret, low)["luck"] > 5
    assert C.odds(good, list(range(100)), ret, low) is None
    assert C.order([0.0 if g else -1.0 for g in good], list(range(n)), low) == 100 and C.order([1.0] * n, list(range(n)), low) == 50


@test
def following_the_call_starts_the_day_after():
    days = sessions("2020-01-01", "2020-01-10")
    n = len(days)
    ret, bill = [None] + [.01] * (n - 1), [0.0] * n
    f = C.follow([1] * (n - 1) + [0], ret, bill, days, ("2020-01-01", "2021"))
    assert f["in"] == 100 and f["switches"] == 0 and f["call"]["year"] == f["hold"]["year"]                # the OFF of the last day changes nothing yet
    g = C.follow([1, 1, 0] + [0] * (n - 3), ret, bill, days, ("2020-01-01", "2021"))
    assert g["in"] == round(100 * 2 / (n - 1))


@test
def a_treasury_line_grows_with_its_yield_and_falls_when_yields_rise():
    x = C.par_index([5.0] * 253)
    assert abs(x[-1] / x[0] - 1.05127) < .002 and C.par_index([5.0, 6.0])[1] < 93.5 and C.par_index([None, 5.0, None, 5.0])[:2] == [100.0, 100.0]


@test
def the_list_is_whole():
    ids = [x[0] for x in M.LIST]
    assert len(ids) == len(set(ids)) == 87 and len(M.VOTERS) == 28 and len(M.BEFORE) == 22 and set(M.BEFORE) <= set(ids) and set(M.HIS) <= set(ids) and ids[0] == "spx" and {x[1] for x in M.LIST} == set(M.GROUPS)
    assert all(x[3] in ("above", "below") and x[0] in M.SOURCES for x in M.LIST)
    assert {x[1] for x in M.LIST if not x[6]} == {"Stocks", "Stocks abroad", "Breadth", "Credit", "Volatility", "Metals and commodities", "Bonds", "Currencies"}        # no funding or crypto metric earned a vote
    for x in M.LIST:                                             # a metric that has no vote says which of the rules it broke
        assert not x[6] or "1998" in x[6] or "2008" in x[6] or "crises" in x[6] or "Covid" in x[6], x
    assert not any(c in x[2] + x[4] + x[6] for x in M.LIST for c in "–—")


GET = world()
DOC, HIST, ONES = B.build(DAYS, GET)


@test
def the_document_is_whole_and_agrees_with_itself():
    json.dumps([DOC, HIST, ONES], allow_nan=False)
    c, v = DOC["call"], [m for m in DOC["metrics"] if m["votes"]]
    assert len(DOC["metrics"]) == 87 and len(v) == c["of"] == 28 and c["on"] == sum(m["vote"] > 0 for m in v) and c["off"] == sum(m["vote"] < 0 for m in v)
    assert abs(c["score"] - (c["on"] - c["off"]) / 28) < .001 and DOC["as_of"] == DAYS[-1]
    s = DOC["spells"]
    assert s[0]["to"] is None and s[0]["from"] == c["since"] and s[0]["on"] == (c["state"] == "on") and len(s) > 10
    for a, b in zip(s, s[1:]):
        assert a["from"] == b["to"] and a["on"] != b["on"]
    assert s[-1]["from"] <= "1996-01-31" and HIST["on"][-1] == s[0]["on"] and len(HIST["d"]) == len(HIST["spx"]) == len(HIST["score"]) == len(HIST["on"])
    assert set(c["to_on"]) | set(c["to_off"]) <= {m["id"] for m in v}
    votes = {m["id"]: m["vote"] for m in v}
    side = c["to_off"] if c["state"] == "on" else c["to_on"]
    if c["near"] and c["near"] <= len(side):
        s2 = c["on"] - c["off"] + sum((-1 if c["state"] == "on" else 1) - votes[k] for k in side[:c["near"]])
        assert abs(s2 / 28) > .3 and (s2 > 0) != (c["state"] == "on")
    n = len(DOC["months"]["m"])
    assert n == 372 and all(len(m["months"]) == n for m in DOC["metrics"]) and DOC["assets"][0]["id"] == "SPX"


def crash_days():
    """300 sessions around one made-up fall for each crisis, on the real calendar"""
    px, p = [], 100.0
    for d in DAYS:
        p *= next((f for a, b, f in (("1998-07-20", "1998-10-08", .9964), ("2007-10-10", "2009-03-09", .9977), ("2020-02-20", "2020-03-23", .982)) if a <= d <= b), 1.0003)
        px.append(p)
    return px


@test
def a_crisis_is_passed_only_by_being_off_in_time_and_staying_off():
    px = crash_days()
    frs = K.frames(DAYS, px)
    assert [f["id"] for f in frs] == ["c98", "c08", "c20"] and all(f["i"] < f["h"] < f["j"] and px[f["h"]] <= (px[f["i"]] + min(px[f["i"]:f["j"] + 1])) / 2 < px[f["h"] - 1] for f in frs)
    f = frs[1]
    on = [1] * len(DAYS)

    def but(*spans, base=on):
        v = list(base)
        for a, b in spans:
            v[a:b] = [-1] * (b - a)
        return v
    good = but(*((x["h"] - 2, x["j"] + 1) for x in frs))
    j = K.judge(good, DAYS, frs)
    assert j["all3"] and j["held"] == 3 and j["luck"] < 1 and j["c08"]["off_from"] == f["h"] - 2 - f["i"] and not j["c08"]["before"] and j["c08"]["stay"] == 100, j
    assert K.held(but((f["h"] + 1, f["j"] + 1)), f)["s"] == "failed"                                            # one day late
    n = f["j"] - f["h"] + 1
    assert K.held(but((f["h"], f["h"] + n // 2)), f)["s"] == "failed" and K.held(but((f["h"], f["h"] + math.ceil(n * 2 / 3))), f)["s"] == "held"      # off for half of what was left is not enough
    late = [None] * (frs[0]["i"] + 1) + good[frs[0]["i"] + 1:]
    k = K.judge(late, DAYS, frs)
    assert k["c98"] == {"s": "late"} and k["held"] == 2 and not k["all3"] and k["late"] == ["1998"]             # never a pass
    assert K.judge([-1] * len(DAYS), DAYS, frs)["luck"] == 100                                                  # off all the time passes by accident
    assert K.judge([None] * len(DAYS), DAYS, frs)["luck"] is None


@test
def a_false_alarm_is_an_off_stretch_with_no_fall_after_it():
    px = crash_days()
    frs = K.frames(DAYS, px)
    i = next(k for k, d in enumerate(DAYS) if d >= "2013-03-01")
    v = [1] * len(DAYS)
    v[i:i + 10], v[i + 100:i + 103] = [-1] * 10, [-1] * 3                                                       # ten days count, three do not
    v[frs[1]["h"]:frs[1]["j"]] = [-1] * (frs[1]["j"] - frs[1]["h"])                                           # a crisis is no alarm of either kind
    a = K.alarms(v, DAYS, px, frs)
    assert a["false"] == 1 and a["right"] == 0, a
    low = list(px)
    low[i + 30] = .9 * low[i]
    assert K.alarms(v, DAYS, low, frs)["right"] == 1


@test
def the_document_shows_every_metric_in_every_crisis():
    for m in DOC["metrics"]:
        c = m["crisis"]
        assert all(c[k]["s"] in ("held", "failed", "late") for k in ("c98", "c08", "c20")) and c["repo"]["s"] in ("off", "on", "none") and c["all3"] == (c["held"] == 3) and "false" in m["alarms"]
    assert [c["id"] for c in DOC["crises"]] == ["c98", "c08", "c20", "repo"] and {m["id"] for m in DOC["metrics"] if m["votes"] and not m["crisis"]["all3"]} == set(DOC["slipped"])
    b = DOC["record"]["before"]
    assert b["votes"] == b["of"] == 22 and b["late"] and DOC["record"]["crisis"]["c08"]["s"] in ("held", "failed") and DOC["record"]["outside"]["n"] < DOC["record"]["late"]["n"]


@test
def a_currency_is_the_official_rate_and_the_markets_for_the_days_after_it():
    import lambda_function as L

    class One(L.Sources):
        def __init__(self):
            pass

        def kept(self, name, make, once=False):
            return {"DEXSDUS": [("2026-12-18", 10.0), ("2026-12-21", 10.1)], "SEK=X": [("2026-12-21", 99.0), ("2026-12-22", 10.2), ("2026-12-23", 102.0), ("2026-12-24", 10.3)],
                    "DEXUSNZ": [("2026-12-21", .5)], "NZD=X": [("2026-12-22", 2.02)], "before-CLP": [("1998-08-31", 475.0)], "CLP=X": [("2026-12-22", 900.0)]}[name]
    s = One()
    assert s.fx("SEK") == [("2026-12-18", 10.0), ("2026-12-21", 10.1), ("2026-12-22", 10.2), ("2026-12-24", 10.3)] and s.fx("NZD") == [("2026-12-21", 2.0), ("2026-12-22", 2.02)]       # a misprint is left out
    assert s.fx("CLP") == [("1998-08-31", 475.0)]
    old, L.http = L.http, lambda u, text=False: "Interest Rate,,(Unit : %)\r\nDate,1Y,2Y\r\n" + ("1974/9/24,10.3,9.3\r\n1974/9/25,10.3,-\r\n" if "all" in u else "2026/12/1,1.6,1.8\r\n,,\r\n\" clear the cache\",,\r\n")
    try:
        assert s.japan() == [("1974-09-24", 9.3), ("2026-12-01", 1.8)]
    finally:
        L.http = old


@test
def tomorrow_never_changes_yesterday():
    """the same engine two hundred sessions earlier says the same about every day it knew"""
    k = len(DAYS) - 200
    d, h, _ = B.build(DAYS[:k], lambda n: [x for x in GET(n) or [] if x[0] <= DAYS[k - 1]])
    j = len(h["d"])
    assert h["d"] == HIST["d"][:j] and h["on"] == HIST["on"][:j] and h["score"] == HIST["score"][:j] and d["call"]["state"] == ("on" if HIST["on"][j - 1] else "off")


class Bucket:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body


@test
def the_whole_run_and_a_day_on_which_nothing_outside_answers():
    import lambda_function as L
    b = Bucket()

    class Fake(L.Sources):
        up = True

        def key(self):
            return "k"

        def table(self):
            return []

        def ask(self, kind, sid):
            if not self.up:
                raise RuntimeError("HTTP 503")
            return GET(kind + ":" + sid)

        def fred(self, sid):
            return [x for x in self.ask("fred", sid) if not sid.startswith("BAML") or x[0] >= "2023-12-31"]

        def warehouse(self, sid):
            return self.ask("fred", sid)

        def yahoo(self, sid):
            return self.ask("yahoo", sid)

        def bank(self, sid):
            return [x for x in GET("bank:" + sid) if x[0] >= "1990"]

        def own(self, what):
            return GET("own:" + what)
    old, L.Sources = L.Sources, Fake
    try:
        a = L.run({}, datetime(2026, 12, 31, 4, 20, tzinfo=timezone.utc), b)
        assert a["ok"] and a["as_of"] == "2026-12-30" and a["call"]["of"] == 28 and not a["notes"], a
        calls = L.get_json(b, L.CALLS)["rows"]
        assert len(calls) == 1 and calls[0][1] == a["call"]["state"]
        again = L.run({}, datetime(2026, 12, 31, 20, 0, tzinfo=timezone.utc), b)
        assert again["as_of"] == "2026-12-30" and L.get_json(b, L.CALLS)["rows"] == calls                    # said once, never again
        Fake.up = False
        c = L.run({}, datetime(2027, 1, 1, 4, 20, tzinfo=timezone.utc), b)
        assert c["call"] == a["call"] and "copy of" in c["notes"]["BAA10Y"]
        assert not any(k.startswith("data/") and "-bank" in k for k in b.o) and sum(k.startswith("data/risk-on-off/m/") for k in b.o) == 87
        doc = L.get_json(b, L.DOC)
        assert doc["said"] == {"from": "2026-12-30", "days": 1, "redrawn": []} and doc["missing"] == []
        b.o[L.CALLS] = b.o[L.CALLS][:20]
        try:
            L.run({}, datetime(2027, 1, 1, 4, 20, tzinfo=timezone.utc), b)
            raise AssertionError("a broken log was written over")
        except AssertionError:
            raise
        except Exception:  # noqa: BLE001
            pass
    finally:
        L.Sources = old


@test
def too_few_votes_keep_the_last_page():
    import lambda_function as L

    class Thin:
        notes = {}

        def __init__(self, *a):
            pass

        def load(self):
            return lambda n: GET(n) if n.startswith("bank:") else []
    old, L.Sources = L.Sources, Thin
    b = Bucket()
    try:
        L.run({}, datetime(2026, 12, 31, 4, 20, tzinfo=timezone.utc), b)
        raise AssertionError("it published")
    except RuntimeError as ex:
        assert "last page stays" in str(ex) and not b.o
    finally:
        L.Sources = old


if __name__ == "__main__":
    if len(sys.argv) > 1:                                         # the page's test document
        keep = {"made_up": "every number behind this document is made up, by tests/run_tests.py world()"}
        thin = {k: v[::5] for k, v in HIST.items() if isinstance(v, list)}
        doc = {"engine": "justhodl-risk-on-off", "version": "2.0.0", "generated_at": "2026-12-31T04:20:00+00:00", **keep, **DOC, "said": {"from": "2026-12-30", "days": 1, "redrawn": []}, "notes": {}, "missing": []}
        row = {"l": [0], "repo": "off", "stay": [100, 100, 100], "luck": 2.2, "false": 1.2, "early": [14.0, 45.0, 1.2], "late": [13.5, 34.3, 0.8], "from": "1991-03-04", "now": -1, "since": "2026-10-30", "way": ["above", "its 200-day average"], "src": "Yahoo", "top": True}
        rows = [{"s": "AMEX:VPL", "n": "Made-up Pacific fund", **row, "c": "yyy"}, {"s": "NYSE:AAA", "n": "Made-up <company>", **row, "l": [0, 1], "c": "nyy", "luck": 7.0, "top": False, "now": None, "since": None},
                {"s": "XETR:BBB", "n": "Made-up young fund", **row, "l": [1], "c": "lyy", "repo": "none", "early": None, "near": "closest stand-in: CCC", "top": False}, {"s": "XX:GONE", "n": "Gone", "l": [0], "no": "history"}]
        cnt = {"of": 3, "read": 2, "near": 0, "late98": 0, "held2": 0, "full": 2, "held": 1, "lucky": .1, "top": 1, "none": 1, "on": 0, "off": 1}
        lists = {"engine": "risk-lists", **keep, "as_of": HIST["as_of"], "captured": "2026-12-26T14:36:00+00:00", "onoff": cnt, "about": {**cnt, "of": 1, "held": 0, "none": 0, "near": 1}, "rows": rows,
                 "lists": [{"id": "1", "n": "Made-up Risk On / Risk Off", "onoff": True, **cnt}, {"id": "2", "n": "Made-up Risk Indicators", "onoff": False, **cnt, "near": 1}]}
        with open(sys.argv[1], "w") as fh:
            json.dump({"lists": lists, "doc": doc, "hist": {"as_of": HIST["as_of"], **thin}, "one": {**ONES["vix"], "rows": ONES["vix"]["rows"][::3]}}, fh, separators=(",", ":"))
        sys.exit()
    for t in TESTS:
        t()
    print("%d tests passed" % len(TESTS))
