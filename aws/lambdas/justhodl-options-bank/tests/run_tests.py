"""justhodl-options-bank offline tests: the provider's chain -> the bank's document, what is refused, a day without a
session, whole runs, and the reader that answers a Massive option request from the bank in Massive's own envelope.
No network, no AWS.  The chains here are made up, in the exact shape of the provider's own.

Run: python3 aws/lambdas/justhodl-options-bank/tests/run_tests.py
"""
from datetime import datetime, timezone
import gzip
import io
import json
import os
import sys
import types
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.puts.append(Key)


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))

import ob_build as B                    # noqa: E402
import lambda_function as L             # noqa: E402
import options_bank_read as R           # noqa: E402
import option_snapshot_capture as CAP   # noqa: E402

L.s3 = FAKE
R._S3 = FAKE
KEYS = lambda: ("KEY-ID-NEVER-PRINTED", "SECRET-NEVER-PRINTED")     # noqa: E731
L.keys = KEYS
READ_CHAIN = L.read_chain


def contract(symbol, expiry, kind, strike, **kw):
    name = "%s%s%s%08d" % (symbol, expiry.replace("-", "")[2:], "C" if kind == "call" else "P", int(round(strike * 1000)))
    row = {"option": name, "bid": 1.0, "bid_size": 10, "ask": 1.2, "ask_size": 12, "iv": 0.2, "open_interest": 100, "volume": 5,
           "delta": 0.5 if kind == "call" else -0.5, "gamma": 0.01, "theta": -0.02, "vega": 0.1, "rho": 0.03, "theo": 1.1,
           "open": 1.0, "high": 1.3, "low": 0.9, "last_trade_price": 1.1, "last_trade_time": "2026-12-01T15:59:00", "prev_day_close": 1.05}
    row.update(kw)
    return row


def payload(symbol="SPY", n=40, spot=680.0, **kw):
    options = []
    for k in range(n):
        strike = 600.0 + 5 * k
        for expiry in ("2026-12-18", "2027-01-15"):
            options.append(contract(symbol, expiry, "call", strike, **kw))
            options.append(contract(symbol, expiry, "put", strike, **kw))
    return {"timestamp": "2026-12-01 21:25:07", "symbol": symbol,
            "data": {"options": options, "current_price": spot, "prev_day_close": spot - 2, "iv30": 15.2, "open": spot - 1, "high": spot + 1,
                     "low": spot - 3, "close": spot, "volume": 61000000, "last_trade_time": "2026-12-01T16:00:00", "symbol": symbol}}


NOW = datetime(2026, 12, 1, 21, 40, tzinfo=timezone.utc)


def test_an_occ_symbol_is_read_and_a_word_is_not():
    assert B.occ("SPY261218C00500000") == {"root": "SPY", "expiry": "2026-12-18", "kind": "call", "strike": 500.0}
    assert B.occ("BRKB270115P00412500")["strike"] == 412.5 and B.occ("BRKB270115P00412500")["kind"] == "put"
    for bad in ("SPY", "", None, "SPY261318C00500000", "spy261218C00500000", "SPY261218X00500000"):
        assert B.occ(bad) is None, bad


def test_a_number_is_finite_or_nothing():
    assert B.num("1.5") == 1.5 and B.num(3) == 3 and B.num(0) == 0
    for bad in (None, True, "x", float("nan"), float("inf"), ""):
        assert B.num(bad) is None, bad


def test_the_session_is_new_yorks_day_once_options_have_stopped():
    assert B.session_of(datetime(2026, 12, 1, 21, 40, tzinfo=timezone.utc)) == "2026-12-01"       # 16:40 in winter
    assert B.session_of(datetime(2026, 12, 1, 21, 10, tzinfo=timezone.utc)) == "2026-11-30"       # 16:10: still trading
    assert B.session_of(datetime(2026, 7, 1, 20, 20, tzinfo=timezone.utc)) == "2026-07-01"        # 16:20 in summer
    assert B.session_of(datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)) == "2026-12-04"        # Saturday -> Friday
    assert B.session_of(datetime(2026, 12, 7, 14, 0, tzinfo=timezone.utc)) == "2026-12-04"        # Monday morning -> Friday


def test_a_chain_is_kept_as_it_came_sorted_and_counted():
    doc = B.chain("SPY", payload(), "2026-12-01T21:40:00+00:00", "2026-12-01")
    assert doc["schema"] == B.SCHEMA and doc["fields"] == B.FIELDS and doc["session"] == "2026-12-01"
    assert doc["counts"]["contracts"] == 160 and doc["counts"]["calls"] == 80 and doc["counts"]["expirations"] == 2
    assert doc["counts"]["open_interest"] == 16000 and doc["counts"]["volume"] == 800 and doc["counts"]["other_roots"] == 0
    assert [r[0] for r in doc["rows"]] == sorted(r[0] for r in doc["rows"]) and len(doc["rows"][0]) == len(B.FIELDS)
    assert doc["underlying"]["price"] == 680.0 and doc["underlying"]["iv30"] == 15.2 and doc["provider_timestamp"] == "2026-12-01 21:25:07"
    assert B.check(doc) is None
    i = doc["fields"].index("lt")
    assert doc["rows"][0][i] == "2026-12-01T15:59:00"


def test_what_the_provider_did_not_give_is_null_and_a_repeat_or_a_word_is_not_a_contract():
    p = payload(n=12)
    p["data"]["options"][0]["iv"] = None
    p["data"]["options"][1]["delta"] = "n/a"
    p["data"]["options"].append(dict(p["data"]["options"][2]))                  # the same contract twice
    p["data"]["options"].append({"option": "not a contract"})
    doc = B.chain("SPY", p, "t", "2026-12-01")
    assert doc["counts"]["contracts"] == 48 and doc["counts"]["not_read"] == 2
    by = {r[0]: r for r in doc["rows"]}
    assert by[p["data"]["options"][0]["option"]][doc["fields"].index("iv")] is None
    assert by[p["data"]["options"][1]["option"]][doc["fields"].index("delta")] is None


def test_what_is_not_a_chain_is_refused():
    assert "not a chain" in B.check(B.chain("SPY", payload(n=2), "t", "2026-12-01"))
    assert "bid or an ask" in B.check(B.chain("SPY", payload(bid=0, ask=0), "t", "2026-12-01"))
    assert "no price" in B.check(B.chain("SPY", payload(spot=0), "t", "2026-12-01"))
    for bad in ({}, {"data": []}, {"data": {"options": "x"}}):
        try:
            B.chain("SPY", bad, "t", "2026-12-01")
            raise AssertionError("kept")
        except ValueError:
            pass
    try:
        B.chain("spy;", payload(), "t", "2026-12-01")
        raise AssertionError("kept")
    except ValueError:
        pass


def test_a_day_without_a_session_repeats_the_chain_before_and_is_told():
    monday = B.chain("SPY", payload(), "t", "2026-12-24")
    holiday = B.chain("SPY", payload(), "t", "2026-12-25")
    assert "no session" in B.check(holiday, monday)
    traded = B.chain("SPY", payload(volume=9, last_trade_time="2026-12-28T15:58:00"), "t", "2026-12-28")
    assert B.check(traded, monday) is None
    assert B.check(monday, monday) is None                                      # the same session read twice is not a holiday


def test_the_list_is_the_core_first_then_what_the_desks_watch_capped():
    desks = {"tickets": {"open": [{"ticker": "zzzz"}, "SPY"]}, "cascade": {"alert_tier": [{"ticker": "AAAA"}], "watch_tier": ["BBBB"]},
             "radar": {"items": [{"ticker": "CCCC", "tier": "HIGH"}, {"ticker": "DDDD", "tier": "LOW"}]}, "momentum": {"leaders": [{"ticker": "EEEE"}, "bad name"]}}
    names, extra = B.pick(B.CORE, desks)
    assert names[:len(B.CORE)] == list(B.CORE) and len(set(B.CORE)) == len(B.CORE) and "HYG" in B.CORE and "IBIT" in B.CORE
    assert names[len(B.CORE):] == ["ZZZZ", "AAAA", "CCCC", "EEEE", "BBBB"] and extra == 5
    assert B.pick(B.CORE, desks, cap=2)[1] == 2 and B.pick(B.CORE, {})[1] == 0


class World:
    """The provider and the clock of a run."""
    def __init__(self, now, chains):
        self.now, self.chains, self.asked = now, chains, []

    def read(self, symbol, *rest):
        self.asked.append(symbol)
        got = self.chains.get(symbol)
        if got is None:
            return None, "HTTP 404", 0
        return got, None, 1000

    def use(self):
        FAKE.store.clear()
        FAKE.puts.clear()
        R._cache.clear()
        L.read_chain = self.read
        world = self

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return world.now
        L.datetime = Clock
        for key in L.DESKS.values():
            FAKE.store[key] = b"{}"
        return self


def doc_at(key):
    return json.loads(gzip.decompress(FAKE.store[key]))


def test_a_run_keeps_every_chain_once_and_a_second_run_asks_for_none_of_them_again():
    w = World(NOW, {"SPY": payload("SPY"), "QQQ": payload("QQQ", spot=600.0), "HYG": payload("HYG", n=1)}).use()
    try:
        out = L.lambda_handler({"symbols": ["SPY", "QQQ", "HYG", "NOPE"]}, None)
        assert out["kept"] == 2 and out["session"] == "2026-12-01" and "not a chain" in out["not_kept"]["HYG"] and out["not_kept"]["NOPE"] == "HTTP 404"
        assert sorted(k for k in FAKE.puts if "/2026/" in k) == ["options-bank/cboe/2026/2026-12-01/QQQ.json.gz", "options-bank/cboe/2026/2026-12-01/SPY.json.gz"]
        man = doc_at(L.MANIFEST)
        assert man["newest_session"] == "2026-12-01" and man["symbols"]["SPY"]["key"].endswith("/SPY.json.gz") and man["symbols"]["SPY"]["contracts"] == 160
        assert w.asked[0] == "SPY", "the sentinel is read first"
        assert all(not k.startswith("data/") for k in FAKE.puts), "a provider's quotes are kept outside data/"
        w.asked.clear()
        FAKE.puts.clear()
        again = L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)
        assert w.asked == [] and again["kept"] == 0 and again["kept_before_this_run"] == 2
        assert not [k for k in FAKE.puts if "/2026/" in k], "a chain kept for the session is never written again"
    finally:
        L.datetime = datetime


def test_a_dry_run_writes_nothing():
    w = World(NOW, {"SPY": payload("SPY")}).use()
    try:
        FAKE.puts.clear()
        out = L.lambda_handler({"dry_run": True, "symbols": ["SPY"]}, None)
        assert out["dry_run"] and out["kept"] == 1 and FAKE.puts == [] and out["sample"]["SPY"]["contracts"] == 160
        assert w.asked == ["SPY"]
    finally:
        L.datetime = datetime


def test_a_holiday_writes_nothing_and_is_remembered():
    w = World(NOW, {"SPY": payload("SPY"), "QQQ": payload("QQQ")}).use()
    try:
        L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)
        w.now = datetime(2026, 12, 2, 21, 40, tzinfo=timezone.utc)              # the provider repeats the day before
        w.asked.clear()
        FAKE.puts.clear()
        out = L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)
        assert "no session" in out["no_session"] and w.asked == ["SPY"] and not [k for k in FAKE.puts if "2026-12-02/" in k]
        w.asked.clear()
        out = L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)                 # asked again that day: nothing is read
        assert w.asked == [] and "no session" in out["no_session"]
        assert doc_at(L.MANIFEST)["symbols"]["SPY"]["session"] == "2026-12-01", "the manifest still points at the last session"
    finally:
        L.datetime = datetime


def test_nothing_is_written_when_the_first_chain_cannot_be_read():
    w = World(NOW, {"QQQ": payload("QQQ")}).use()
    try:
        FAKE.puts.clear()
        out = L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)
        assert "could not be read" in out["stopped"] and FAKE.puts == [] and w.asked == ["SPY"]
    finally:
        L.datetime = datetime


def banked():
    w = World(NOW, {"SPY": payload("SPY"), "QQQ": payload("QQQ", spot=600.0)}).use()
    try:
        L.lambda_handler({"symbols": ["SPY", "QQQ"]}, None)
    finally:
        L.datetime = datetime
    return w


def ask(url, now=NOW):
    raw = R.answer(url, now)
    return json.loads(raw) if raw else None


def test_the_reader_answers_a_chain_request_in_massives_envelope():
    banked()
    d = ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=250&apiKey=KEY-NEVER-PRINTED")
    assert d["status"] == "OK" and len(d["results"]) == 160 and "next_url" not in d and d["request_id"].startswith("bank-cboe-")
    assert d["stand_in"] == {"source": "alpaca-indicative", "session": "2026-12-01", "captured_at": NOW.isoformat(timespec="seconds"), "bank": "justhodl-options-bank"}
    r = d["results"][0]
    assert r["details"] == {"contract_type": "call", "exercise_style": "american", "expiration_date": "2026-12-18", "shares_per_contract": 100,
                            "strike_price": 600, "ticker": "O:SPY261218C00600000"}
    assert r["implied_volatility"] == 0.2 and r["greeks"] == {"delta": 0.5, "gamma": 0.01, "theta": -0.02, "vega": 0.1} and r["open_interest"] == 100
    assert r["day"]["volume"] == 5 and r["day"]["close"] == 1.1 and r["day"]["previous_close"] == 1.05 and r["last_quote"]["midpoint"] == 1.1
    assert r["underlying_asset"]["ticker"] == "SPY" and r["underlying_asset"]["price"] == 680.0 and r["break_even_price"] == 601.1
    stamp = int(NOW.timestamp()) * 10 ** 9
    assert r["day"]["last_updated"] == stamp and r["last_trade"]["sip_timestamp"] == int(datetime(2026, 12, 1, 20, 59, tzinfo=timezone.utc).timestamp()) * 10 ** 9
    assert "KEY-NEVER-PRINTED" not in json.dumps(d)


def test_filters_order_and_pages_are_massives():
    banked()
    d = ask("https://api.massive.com/v3/snapshot/options/SPY?expiration_date=2027-01-15&strike_price.gte=650&strike_price.lte=700&contract_type=put&limit=250")
    assert [r["details"]["strike_price"] for r in d["results"]] == [650, 655, 660, 665, 670, 675, 680, 685, 690, 695, 700]
    assert {r["details"]["contract_type"] for r in d["results"]} == {"put"} and {r["details"]["expiration_date"] for r in d["results"]} == {"2027-01-15"}
    d = ask("https://api.polygon.io/v3/snapshot/options/SPY?expiration_date.gte=2027-01-01&sort=strike_price&order=desc&limit=3")
    assert [r["details"]["strike_price"] for r in d["results"]] == [795, 795, 790] and d["next_url"].startswith("https://api.polygon.io/v3/snapshot/options/SPY?cursor=")
    # every page once, none twice, on the host that was asked, and the cursor passes the reviewed-address checks
    url, seen, pages = "https://api.massive.com/v3/snapshot/options/SPY?limit=50&sort=ticker&order=asc", [], 0
    while url:
        d = ask(url)
        seen += [r["details"]["ticker"] for r in d["results"]]
        pages += 1
        url = d.get("next_url")
        if url:
            assert url.startswith("https://api.massive.com/v3/snapshot/options/SPY?cursor=")
            assert set(urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)) == {"cursor"}
            assert CAP.next_url(url, "SPY") == url
    assert pages == 4 and len(seen) == 160 == len(set(seen)) and seen == sorted(seen)
    assert ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=251") is None and ask("https://api.polygon.io/v3/snapshot/options/SPY?as_of=2026-01-01") is None
    assert ask("https://api.polygon.io/v3/snapshot/options/SPY?cursor=garbage") is None
    assert ask("https://example.com/v3/snapshot/options/SPY") is None


def test_no_volatility_means_no_greeks_and_no_trade_means_an_empty_day():
    w = World(NOW, {"SPY": payload("SPY", iv=0, delta=0, gamma=0, volume=0)}).use()
    try:
        L.lambda_handler({"symbols": ["SPY"]}, None)
    finally:
        L.datetime = datetime
    r = ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=1")["results"][0]
    assert "implied_volatility" not in r and r["greeks"] == {} and r["day"] == {} and r["open_interest"] == 100


def test_one_contract_the_contract_list_and_a_contracts_bar():
    banked()
    one = ask("https://api.polygon.io/v3/snapshot/options/SPY/O:SPY261218P00650000")
    assert one["results"]["details"]["ticker"] == "O:SPY261218P00650000" and one["results"]["greeks"]["delta"] == -0.5
    assert ask("https://api.polygon.io/v3/snapshot/options/SPY/O:SPY261218P00123000") is None
    lst = ask("https://api.polygon.io/v3/reference/options/contracts?underlying_ticker=QQQ&expiration_date=2026-12-18&contract_type=call&limit=1000&apiKey=k")
    assert len(lst["results"]) == 40 and lst["results"][0] == {"cfi": "OC", "contract_type": "call", "exercise_style": "american", "expiration_date": "2026-12-18",
                                                             "primary_exchange": "BATO", "shares_per_contract": 100, "strike_price": 600, "ticker": "O:QQQ261218C00600000",
                                                             "underlying_ticker": "QQQ"}
    assert ask("https://api.polygon.io/v3/reference/options/contracts?limit=10") is None, "every contract of the market is not ours to answer"
    assert ask("https://api.polygon.io/v3/reference/options/contracts?underlying_ticker=QQQ&expired=true") is None
    bar = ask("https://api.polygon.io/v2/aggs/ticker/O:SPY261218C00600000/prev?adjusted=true")
    assert bar["resultsCount"] == 1 and bar["results"][0] == {"T": "O:SPY261218C00600000", "v": 5, "o": 1.0, "c": 1.1, "h": 1.3, "l": 0.9,
                                                             "t": int(datetime(2026, 12, 1, 21, 0, tzinfo=timezone.utc).timestamp()) * 1000}
    assert bar["ticker"] == "O:SPY261218C00600000" and bar["adjusted"] is True


def test_a_chain_not_kept_or_grown_old_is_not_an_answer():
    banked()
    assert ask("https://api.polygon.io/v3/snapshot/options/IWM?limit=10") is None
    assert ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=10", datetime(2026, 12, 6, 12, tzinfo=timezone.utc)) is not None
    assert ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=10", datetime(2026, 12, 7, 12, tzinfo=timezone.utc)) is None


def test_it_asks_one_provider_prints_once_a_run_and_starts_no_engine():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(HERE, "..", "source", "ob_build.py"), encoding="utf-8").read()
    assert "polygon.io" not in src and "massive.com" not in src and "apikey" not in src.lower() and "managed_secret" not in src
    for word in ("lambda_client", ".invoke(", "put_events", "sqs", "sns"):
        assert word not in src, word
    for word in ("urllib", "boto3", "socket", "http"):
        assert word not in pure, "the builder is pure: " + word
    assert "\x40" not in src and "\x40" not in pure


def snap(bid=1.0, ask=1.2, last=1.1, traded="2026-12-01T20:59:58.123456789Z", day="2026-12-01T05:00:00Z", vol=7, iv=0.21):
    s = {"latestQuote": {"bp": bid, "bs": 10, "ap": ask, "as": 12, "t": "2026-12-01T21:14:59Z"},
         "latestTrade": {"p": last, "s": 1, "t": traded},
         "prevDailyBar": {"o": 1.0, "h": 1.1, "l": 0.9, "c": 1.04, "v": 3, "t": "2026-11-30T05:00:00Z"},
         "impliedVolatility": iv, "greeks": {"delta": 0.52, "gamma": 0.011, "theta": -0.021, "vega": 0.12, "rho": 0.031}}
    if day:
        s["dailyBar"] = {"o": 1.01, "h": 1.3, "l": 0.95, "c": last, "v": vol, "t": day}
    return s


STOCK = {"latestTrade": {"p": 681.2, "t": "2026-12-01T21:39:00Z"}, "dailyBar": {"o": 679, "h": 683, "l": 676, "c": 680.5, "v": 900000, "t": "2026-12-01T05:00:00Z"},
         "prevDailyBar": {"c": 678.0, "t": "2026-11-30T05:00:00Z"}}


def test_alpacas_snapshots_and_contract_list_become_the_same_chain():
    snaps, contracts = {}, []
    for k in range(15):
        for kind in "CP":
            name = "SPY261218%s%08d" % (kind, (600 + 5 * k) * 1000)
            snaps[name] = snap()
            contracts.append({"symbol": name, "open_interest": "250", "open_interest_date": "2026-11-30"})
    snaps["SPY261218C00700000"] = snap(day="2026-11-27T05:00:00Z", traded="2026-11-27T18:00:00Z")      # did not trade on the session
    contracts.append({"symbol": "SPY270115C00900000", "open_interest": "3"})                           # listed, never quoted
    payload = B.alpaca_payload("SPY", snaps, contracts, STOCK, "2026-12-01", "2026-12-01T21:40:00+00:00")
    doc = B.chain("SPY", payload, "2026-12-01T21:40:00+00:00", "2026-12-01", "alpaca-indicative")
    assert doc["source"] == "alpaca-indicative" and doc["counts"]["contracts"] == 32 and B.check(doc) is None and B.idle(doc) is None
    assert doc["underlying"]["price"] == 680.5 and doc["underlying"]["prev_close"] == 678.0 and doc["underlying"]["volume"] is None and doc["underlying"]["iv30"] is None
    i = {f: n for n, f in enumerate(doc["fields"])}
    row = {r[0]: r for r in doc["rows"]}
    r = row["SPY261218C00600000"]
    assert [r[i[f]] for f in ("bid", "bs", "ask", "as", "iv", "oi", "vol", "delta", "rho", "theo", "open", "high", "low", "last", "pc")] == \
        [1.0, 10, 1.2, 12, 0.21, 250, 7, 0.52, 0.031, None, 1.01, 1.3, 0.95, 1.1, 1.04]
    assert r[i["lt"]] == "2026-12-01T15:59:58", "the trade's time in New York, as the reader reads it"
    old = row["SPY261218C00700000"]
    assert old[i["vol"]] is None and old[i["open"]] is None and old[i["pc"]] == 1.1 and old[i["oi"]] is None
    never = row["SPY270115C00900000"]
    assert never[i["oi"]] == 3 and never[i["bid"]] is None and never[i["last"]] is None
    quiet = B.alpaca_payload("SPY", {n: snap(day="2026-11-30T05:00:00Z", traded="2026-11-30T20:00:00Z") for n in snaps}, contracts, STOCK, "2026-12-01", "x")
    qdoc = B.chain("SPY", quiet, "x", "2026-12-01", "alpaca-indicative")
    assert "no session" in B.idle(qdoc) and qdoc["counts"]["traded"] == 0


def test_provider_times_are_read_as_utc_and_told_in_new_york():
    assert B.utc("2026-12-01T20:59:58.123456789Z") == datetime(2026, 12, 1, 20, 59, 58, tzinfo=timezone.utc)
    assert B.utc("2026-07-01T16:00:00-04:00") == datetime(2026, 7, 1, 20, 0, tzinfo=timezone.utc)
    for bad in (None, "", "2026-12-01", "2026-12-01T20:59:58", "yesterday"):
        assert B.utc(bad) is None, bad
    assert B.ny_day("2026-12-01T05:00:00Z") == "2026-12-01" and B.ny_day("2026-07-01T04:00:00Z") == "2026-07-01"
    assert B.new_york(datetime(2026, 7, 1, 20, 0, tzinfo=timezone.utc)) == datetime(2026, 7, 1, 16, 0)


def test_without_keys_it_asks_nothing_and_writes_nothing():
    w = World(NOW, {"SPY": payload("SPY")}).use()
    L.keys = lambda: None
    try:
        FAKE.puts.clear()
        out = L.lambda_handler({}, None)
        assert "waiting_for_keys" in out and w.asked == [] and FAKE.puts == [] and "/justhodl/alpaca/api-key-id" in out["waiting_for_keys"]
    finally:
        L.keys = KEYS
        L.datetime = datetime


def test_one_chain_is_read_page_by_page_from_the_host_the_keys_answer_on():
    import urllib.error as UE
    calls = []
    names = ["SPY261218C%08d" % ((600 + k) * 1000) for k in range(30)]

    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake(req, timeout=None):
        url = req.full_url
        calls.append(url)
        assert req.headers.get("Apca-api-key-id") == "KEY-ID-NEVER-PRINTED"
        q = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
        if url.startswith("https://paper-api.alpaca.markets/"):
            raise UE.HTTPError(url, 401, "unauthorized", {}, None)
        if "/v2/options/contracts" in url:
            assert q["expiration_date_lte"] == ["2029-12-05"] and q["status"] == ["active"]
            return Resp(json.dumps({"option_contracts": [{"symbol": n, "open_interest": "40"} for n in names], "next_page_token": None}).encode())
        if "/options/snapshots/SPY" in url:
            first = "page_token" not in q
            part = names[:20] if first else names[20:]
            return Resp(json.dumps({"snapshots": {n: snap() for n in part}, "next_page_token": "P2" if first else None}).encode())
        if "/v2/stocks/snapshots" in url:
            return Resp(json.dumps({"SPY": STOCK}).encode())
        raise AssertionError(url)

    real, gap = L.urllib.request.urlopen, L.GAP_S
    L.urllib.request.urlopen, L.GAP_S = fake, 0
    L._trading.clear()
    try:
        payload, why, n = READ_CHAIN("SPY", "2026-12-01", KEYS(), "2026-12-01T21:40:00+00:00")
        assert why is None, why
        assert n == 30 and len(payload["data"]["options"]) == 30 and payload["data"]["current_price"] == 680.5
        assert L._trading == ["https://api.alpaca.markets"] and sum("snapshots/SPY" in c for c in calls) == 2
        calls.clear()
        READ_CHAIN("SPY", "2026-12-01", KEYS(), "x")
        assert not [c for c in calls if "paper-api" in c], "the host that answered is remembered"
        assert not [c for c in calls if "KEY-ID" in c or "SECRET" in c], "keys travel in headers, never in an address"
    finally:
        L.urllib.request.urlopen, L.GAP_S = real, gap
        L._trading.clear()


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
