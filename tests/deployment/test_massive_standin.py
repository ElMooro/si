"""massive_standin: the day Massive refuses, the warehouse answers in its place (Khalid, 2026-12-01: "One fleet-wide deploy
so those 96 engines fall back to FMP instead of Massive").

While Massive answers, nothing changes.  When it refuses (HTTP 401 / 402 / 403) - or the switch says "off" - a request
for daily bars, the whole-market file, a stock snapshot or an option chain is answered from the bucket in Massive's own
envelope; anything the warehouse does not hold is refused exactly as a closed account would refuse it.
"""
import gzip
import io
import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))

import massive_standin as ms          # noqa: E402
import options_bank_read as obr       # noqa: E402
import polygon_bankfirst as pb        # noqa: E402

NOW = datetime(2026, 12, 2, 14, 0, tzinfo=timezone.utc)        # Wednesday morning: Tuesday Dec 1 is the last completed session


class S3:
    def __init__(self):
        self.store, self.gets, self.written = {}, [], {}

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": self.written.get(Key, NOW - timedelta(days=1))}

    def keep(self, key, doc, days_old=1):
        self.store[key] = gzip.compress(json.dumps(doc).encode())
        self.written[key] = NOW - timedelta(days=days_old)


def fresh(switch=None):
    s3 = S3()
    ms._S3 = obr._S3 = pb._S3 = s3
    for cache in (ms._series_cache, ms._doc_cache, ms._object_cache, ms._news_cache, ms._market_cache, obr._cache, pb._cache):
        cache.clear()
    ms._switch.update(at=0.0, mode="auto")
    ms._said["refused"] = False
    ms._said["first"] = False
    ms._said["off"] = False
    ms._left.clear()
    ms._scale.update(at=0.0, doc=None)
    for k in ms.STATS:
        ms.STATS[k] = 0
    os.environ.pop("MASSIVE_STANDIN_MODE", None)
    if switch:
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": switch}).encode()
    return s3


def price_bank(s3, symbol, days, base=100.0, root=None, written=None):
    rows = [{"symbol": symbol, "date": d, "open": base + i, "high": base + i + 2, "low": base + i - 1, "close": base + i + 1, "volume": 1000 + i,
             "change": 1, "changePercent": 1, "vwap": base + i + 0.5} for i, d in enumerate(days)]
    s3.store[(root or ms.FMP_ROOT) + ms._key_name(symbol)] = gzip.compress(json.dumps(list(reversed(rows))).encode())
    if written is not None:
        s3.written[(root or ms.FMP_ROOT) + ms._key_name(symbol)] = written


LATER = datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc)      # a day on: the coin bank wrote at 00:20 UTC, a day after 1 December ended
COIN_WRITTEN = datetime(2026, 12, 3, 0, 20, tzinfo=timezone.utc)


DAYS = ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27", "2026-11-30", "2026-12-01"]


def ask(url, now=NOW):
    raw = ms.stand_in(url, now)
    return json.loads(raw) if raw else None


def test_a_day_without_a_session_is_answered_as_massive_answers_it():
    # ops 7269: three engines ask the eight holidays of a year again at every run; Massive answers HTTP 200 with both counts
    # 0 and no results.  The warehouse answers the same for a weekend and for a weekday a bank has written down as no session.
    s3 = fresh()
    day = "https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true&apiKey=K"
    assert ask(day % "2026-11-26") is None, "nothing written down: a missing file is not read as a holiday"
    s3.store["data/warm/polygon-full/manifest.json"] = json.dumps({"holidays": ["2026-09-07", "2026-11-26"]}).encode()
    s3.store["data/warm/us-eod/manifest.json"] = json.dumps({"no_session": {"2026-07-03": "FMP's file holds 0 US rows of this date"}}).encode()
    ms._doc_cache.clear()
    got = ask(day % "2026-11-26")
    assert {k: got[k] for k in ("adjusted", "queryCount", "resultsCount", "status")} == {"adjusted": True, "queryCount": 0, "resultsCount": 0, "status": "OK"} and "results" not in got
    assert got["stand_in"]["source"] == "no whole-market file for 2026-11-26: recorded as no session by the whole-market bank"
    assert ask(day % "2026-07-03")["stand_in"]["source"].endswith("recorded as no session by the FMP day-file bank")
    assert ask(day % "2026-11-28")["stand_in"]["source"].endswith("a weekend") and ask(day % "2026-11-29")["resultsCount"] == 0
    assert ask(day % "2026-11-27") is None, "a weekday no bank wrote down is not answered, file or no file"
    assert ask(day % "2026-12-02") is None and ask(day % "2026-12-03") is None, "today and a day to come are not answered"
    assert ask((day % "2026-11-26").replace("adjusted=true", "adjusted=false")) is None
    s3.keep(ms.GROUPED_KEY % ("2026", "2026-11-26"), {"results": [{"T": "AAPL", "c": 1}], "resultsCount": 1})
    assert ask(day % "2026-11-26")["resultsCount"] == 1, "a file that is kept is always the answer"
    assert ms.STATS["grouped"] == 5


def test_off_answers_from_the_warehouse_alone_and_says_once_what_it_withheld(capsys=None):
    import contextlib
    ask_open = lambda u: urllib.request.build_opener().open(u)      # noqa: E731 - never urlopen: another module's test may have left its own in place
    s3 = fresh("off")
    price_bank(s3, "AAPL", DAYS)
    seen = []
    ms.uninstall()
    real = urllib.request.OpenerDirector.open
    urllib.request.OpenerDirector.open = lambda self, u, data=None, timeout=None: seen.append(u) or (_ for _ in ()).throw(AssertionError("the network was reached"))
    ms.install()
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            got = json.loads(ask_open("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-23/2026-12-01?adjusted=true&apiKey=K").read())
            for _ in range(3):
                try:
                    ask_open("https://api.polygon.io/v3/snapshot/options/SPY?apiKey=K")
                    raise AssertionError("an option chain nobody keeps was answered")
                except urllib.error.HTTPError as e:
                    assert e.code == 403
            # the bars of ONE name nobody keeps: "not found", never the closed account's 403 - the corporate actions engine
            # reads a 403 on a session over a year old as the floor of the whole account's history (ops 6806) and would stop
            # asking for every other ticker's older dividends
            for url in ("https://api.polygon.io/v2/aggs/ticker/ZZZQ/range/1/day/2024-03-01/2024-03-01?adjusted=false&apiKey=K",
                        "https://api.polygon.io/v2/aggs/ticker/ZZZQ/prev?adjusted=true&apiKey=K"):
                try:
                    ask_open(url)
                    raise AssertionError("bars nobody keeps were answered")
                except urllib.error.HTTPError as e:
                    assert e.code == 404 and "apiKey=K" not in e.url and b"keeps no bars of this name" in e.read()
            try:
                ask_open("https://api.polygon.io/v2/aggs/ticker/O:SPY261218C00600000/prev?apiKey=K")
                raise AssertionError("an option contract nobody keeps was answered")
            except urllib.error.HTTPError as e:
                assert e.code == 403, "an option contract is the options bank's kind: the closed account's answer"
    finally:
        ms.uninstall()
        urllib.request.OpenerDirector.open = real
    said = out.getvalue().strip().split("\n")
    assert got["resultsCount"] == len(DAYS) and not seen
    assert said == ["[massive-standin] Massive is off: the warehouse answers alone, what it does not hold is refused here",
                    "[massive-standin] Massive is off: nothing held for /v3/snapshot/options/<name> - refused here",
                    "[massive-standin] Massive is off: nothing held for /v2/aggs/ticker/<name>/range/1/day/<day>/<day> - refused here",
                    "[massive-standin] Massive is off: nothing held for /v2/aggs/ticker/<name>/prev - refused here"], said
    assert (ms.STATS["off"], ms.STATS["withheld"], ms.STATS["sent_on"]) == (1, 6, 0)


def test_a_coins_day_is_handed_out_only_once_it_is_finished_at_its_source():
    # ops 7270 / 7271 (ten large coins, four days): read twenty minutes after midnight UTC, FMP's row of the day just over
    # carries 29-56% of the dollars it carries a day later and a close 0.4% off; Massive's bar of that day is final at
    # midnight.  A coin's row is handed out only when its file was written COIN_SETTLE_HOURS after the day ended.
    days = DAYS + ["2026-12-02"]
    url = "https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-27/2026-12-03"
    one = "https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-12-02/2026-12-02"
    prev = "https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev"
    s3 = fresh()
    price_bank(s3, "BTCUSD", days, base=90000.0, root=ms.EXCHANGE_ROOT, written=COIN_WRITTEN)      # written 00:20 on 3 December
    got = ask(url, LATER)
    assert [r["c"] for r in got["results"]] == [90004.0, 90005.0, 90006.0], "2 December had been over for twenty minutes: withheld"
    assert got["stand_in"]["newest"] == "2026-12-01" and got["stand_in"]["withheld"].startswith("2026-12-02 and later: not a finished day at the source")
    assert ask(one, LATER) is None, "a window of withheld days only is not answered: 'no bars' would not be true"
    assert ask(prev, LATER) is None, "nor is an older bar handed out as the previous close"
    s3 = fresh()
    price_bank(s3, "BTCUSD", days, base=90000.0, root=ms.EXCHANGE_ROOT, written=datetime(2026, 12, 3, 20, 5, tzinfo=timezone.utc))
    late = datetime(2026, 12, 3, 21, 0, tzinfo=timezone.utc)
    got = ask(url, late)
    assert [r["c"] for r in got["results"]][-1] == 90007.0 and "withheld" not in got["stand_in"], "written twenty hours after the day ended: finished"
    assert ask(prev, late)["results"][0]["c"] == 90007.0 and ask(one, late)["resultsCount"] == 1
    # the switch may carry the hour once it is measured and the coin bank runs after it: no deploy
    s3 = fresh()
    s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "coin_day_final_after_hours": 5}).encode()
    price_bank(s3, "BTCUSD", days, base=90000.0, root=ms.EXCHANGE_ROOT, written=datetime(2026, 12, 3, 5, 20, tzinfo=timezone.utc))
    assert ms._coin_settle_hours() == 5.0 and [r["c"] for r in ask(url, LATER)["results"]][-1] == 90007.0
    for bad in ("soon", -1, 500, True, None):
        s3 = fresh()
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "coin_day_final_after_hours": bad}).encode()
        assert ms._coin_settle_hours() == ms.COIN_SETTLE_HOURS == 20.0, "a figure that cannot be an hour count changes nothing"
    # a stock, a pair and an index are their source's finished rows already: nothing is withheld from them
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    price_bank(s3, "EURUSD", DAYS, base=1.0)
    assert len(ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-23/2026-12-01")["results"]) == 6
    assert len(ask("https://api.polygon.io/v2/aggs/ticker/C:EURUSD/range/1/day/2026-11-23/2026-12-01")["results"]) == 6
    # the coins' whole-market day: a day the coin bank built before it was finished is not an answer, Massive's own file always is
    day = "https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-12-02?adjusted=true&apiKey=K"
    built = {"adjusted": True, "resultsCount": 1, "status": "OK", "request_id": "stand-in", "results": [{"T": "X:BTCUSD", "c": 90000.0, "v": 4.9, "t": 1}]}
    key = ms.SHELF_ROOT + "grouped-crypto/2026/2026-12-02.json.gz"
    s3 = fresh()
    s3.keep(key, built)
    s3.written[key] = COIN_WRITTEN
    assert ask(day, LATER) is None, "built twenty minutes after the day ended"
    s3.written[key] = datetime(2026, 12, 4, 0, 20, tzinfo=timezone.utc)
    ms._object_cache.clear()
    assert ask(day, datetime(2026, 12, 4, 1, 0, tzinfo=timezone.utc))["stand_in"]["source"] == "shelf grouped-crypto", "built a day later: finished"
    s3 = fresh()
    s3.keep(key, built)
    s3.written[key] = COIN_WRITTEN
    own = {"results": [{"T": "X:BTCUSD", "c": 90010.0, "v": 13.0, "t": 2}], "status": "OK"}
    s3.keep(ms.BANK_ROOT + "grouped-crypto/2026/2026-12-02.json.gz", own)
    assert ask(day, LATER)["stand_in"]["source"] == "polygon-bank grouped-crypto", "Massive's own file of the day stands in for the unfinished built one"


def test_the_coins_newest_day_is_not_taken_from_the_copy_built_at_midnight():
    # ops 7270 / 7271: the coin bank's copy of a day, built twenty minutes after that day ended, carried 38% of the dollars
    # Massive's own file shows (FMP fills a day's row in afterwards); the coin 200-day engine prunes its list by the newest
    # day's dollars traded.  So that copy is never an answer: the day is not held until Massive's own file, or a shelf file, is.
    s3 = fresh()
    url = "https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-12-01?adjusted=true&apiKey=K"
    built = {"adjusted": True, "queryCount": 1, "resultsCount": 1, "status": "OK", "request_id": "stand-in", "results": [{"T": "X:BTCUSD", "c": 90000.0, "v": 4.9, "t": 1}]}
    s3.keep(ms.SHELF_ROOT + "_built/grouped-crypto/2026/2026-12-01.json.gz", built)
    assert ask(url) is None
    own = {"results": [{"T": "X:BTCUSD", "c": 90010.0, "v": 13.0, "t": 2}], "status": "OK"}
    s3.keep(ms.BANK_ROOT + "grouped-crypto/2026/2026-12-01.json.gz", own)
    ms._object_cache.clear()
    assert ask(url)["results"] == own["results"] and ask(url)["stand_in"]["source"] == "polygon-bank grouped-crypto"


def test_a_massive_ticker_is_read_from_the_right_shelf():
    assert ms.source_of("AAPL") == ("stock", "AAPL") and ms.source_of("BRK.B") == ("stock", "BRK-B")
    assert ms.source_of("C:EURUSD") == ("pair", "EURUSD") and ms.source_of("X:BTCUSD") == ("coin", "BTCUSD")
    assert ms.source_of("I:SPX") == ("index", "^GSPC") and ms.source_of("I:VIX") == ("index", "^VIX") and ms.source_of("I:NOPE") is None
    for bad in ("O:SPY261218C00500000", "BACpB", "aapl", "../x", "C:EURUSDX", ""):
        assert ms.source_of(bad) is None, bad


def test_daily_bars_come_from_the_price_bank_in_massives_envelope():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    d = ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-24/2026-12-02?adjusted=true&sort=asc&limit=5000&apiKey=K")
    assert d["status"] == "OK" and d["ticker"] == "AAPL" and d["adjusted"] is True and d["resultsCount"] == 5 == len(d["results"]) == d["queryCount"]
    first = d["results"][0]
    assert first == {"v": 1001, "o": 101.0, "c": 102.0, "h": 103.0, "l": 100.0, "t": int(datetime(2026, 11, 24, 5, tzinfo=timezone.utc).timestamp() * 1000)}
    assert "vw" not in first and "n" not in first and d["stand_in"] == {"source": "fmp-price-bank", "newest": "2026-12-01", "not_carried": ["vw", "n"]}
    assert "K" not in json.dumps(d).replace("OK", "")
    d = ask("https://api.massive.com/v2/aggs/ticker/AAPL/range/1/day/2026-11-01/2026-12-02?sort=desc&limit=2")
    assert [r["c"] for r in d["results"]] == [106.0, 105.0], "the newest two, newest first"
    summer = ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-23/2026-11-23")
    assert summer["results"][0]["t"] == int(datetime(2026, 11, 23, 5, tzinfo=timezone.utc).timestamp() * 1000)
    assert ms._midnight_ms("2026-07-01", "stock") == int(datetime(2026, 7, 1, 4, tzinfo=timezone.utc).timestamp() * 1000)
    assert ms._midnight_ms("2026-07-01", "index") == int(datetime(2026, 7, 1, 5, tzinfo=timezone.utc).timestamp() * 1000), "an index is stamped at Chicago's midnight"
    assert ms._midnight_ms("2026-12-01", "index") == int(datetime(2026, 12, 1, 6, tzinfo=timezone.utc).timestamp() * 1000)
    assert ms._midnight_ms("2026-07-01", "pair") == int(datetime(2026, 7, 1, tzinfo=timezone.utc).timestamp() * 1000)


def test_the_previous_close_is_the_last_completed_session_with_its_ticker():
    s3 = fresh()
    price_bank(s3, "SPY", DAYS, base=600.0)
    d = ask("https://api.massive.com/v2/aggs/ticker/SPY/prev?adjusted=true")
    assert d["ticker"] == "SPY" and d["adjusted"] is True and len(d["results"]) == 1
    assert d["results"][0]["T"] == "SPY" and d["results"][0]["c"] == 606.0
    # during Wednesday's session the forming bar is there, and the previous close is still Tuesday's
    s3.store[ms.TODAY_KEY] = gzip.compress(json.dumps({"session": "2026-12-02", "as_of": "x", "rows": {"SPY": [610, 612, 609, 611, 5000, None, 1796220000000]}}).encode())
    ms._doc_cache.clear()
    d = ask("https://api.massive.com/v2/aggs/ticker/SPY/prev", datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
    assert d["results"][0]["c"] == 606.0
    d = ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/2026-12-01/2026-12-02", datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
    assert [r["c"] for r in d["results"]] == [606.0, 611] and d["stand_in"]["source"] == "fmp-price-bank+forming-bar"
    # the label names only the files whose rows are IN the answer: a window that ends on Tuesday holds no forming bar
    d = ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/2026-11-24/2026-12-01", datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
    assert d["results"][-1]["c"] == 606.0 and d["stand_in"]["source"] == "fmp-price-bank", d["stand_in"]
    d = ask("https://api.massive.com/v2/aggs/ticker/SPY/prev", datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
    assert "forming-bar" not in d["stand_in"]["source"]
    # Massive's previous close turns at New York's midnight, not at the close: that evening it is still Tuesday's ...
    d = ask("https://api.massive.com/v2/aggs/ticker/SPY/prev", datetime(2026, 12, 2, 23, 9, tzinfo=timezone.utc))
    assert d["results"][0]["c"] == 606.0
    # ... and after New York's midnight it is Wednesday's, from the forming-bar file until the price bank has the day
    d = ask("https://api.massive.com/v2/aggs/ticker/SPY/prev", datetime(2026, 12, 3, 5, 30, tzinfo=timezone.utc))
    assert d["results"][0]["c"] == 611 and d["results"][0]["t"] == int(datetime(2026, 12, 2, 9, tzinfo=timezone.utc).timestamp() * 1000), \
        "a stock's previous close is stamped at 04:00 New York of its session, where Massive stamps it"


def market_file(s3, day, bars):
    s3.keep(ms.GROUPED_KEY % (day[:4], day), {"status": "OK", "results": [{"T": t, "o": o, "h": h, "l": lo, "c": c, "v": v, "t": 0} for t, (o, h, lo, c, v) in bars.items()]})


def test_a_tickers_own_file_a_session_behind_is_caught_up_from_the_whole_market_day_files():
    s3 = fresh()
    price_bank(s3, "MSFT", DAYS[:-2], base=400.0)                 # its own file stops at Friday Nov 27: Monday and Tuesday are not in it yet
    price_bank(s3, "AAPL", DAYS)                                  # this one is up to date
    market_file(s3, "2026-11-30", {"MSFT": (480.0, 490.0, 479.0, 487.2, 3000), "AAPL": (104.0, 106.5, 103.0, 104.9, 1100)})
    market_file(s3, "2026-12-01", {"MSFT": (486.0, 488.0, 470.0, 475.46, 3400), "AAPL": (105.0, 107.5, 104.0, 105.9, 1200)})
    d = ask("https://api.polygon.io/v2/aggs/ticker/MSFT/prev?adjusted=true")
    assert d["results"][0]["c"] == 475.46 and d["results"][0]["v"] == 3400 and d["stand_in"]["source"] == "whole-market day file", "yesterday's close, not the day before's"
    assert d["results"][0]["t"] == int(datetime(2026, 12, 1, 9, tzinfo=timezone.utc).timestamp() * 1000)
    rng = ask("https://api.polygon.io/v2/aggs/ticker/MSFT/range/1/day/2026-11-25/2026-12-02?adjusted=true&sort=asc")
    assert [r["c"] for r in rng["results"]] == [403.0, 404.0, 487.2, 475.46] and rng["results"][-1]["t"] == int(datetime(2026, 12, 1, 5, tzinfo=timezone.utc).timestamp() * 1000)
    assert rng["stand_in"]["source"] == "fmp-price-bank+day-files"
    own = ask("https://api.polygon.io/v2/aggs/ticker/AAPL/prev")
    assert own["results"][0]["c"] == 105.9 and own["stand_in"]["source"] == "whole-market day file", "the day file is the previous close of every ticker it holds"
    assert ask("https://api.polygon.io/v2/aggs/ticker/AAPL/prev?adjusted=false") is None, "as traded needs the ticker's split history"
    days = ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-27/2026-12-02?adjusted=true")
    assert [r["c"] for r in days["results"]] == [104, 105, 106] and days["stand_in"]["source"] == "fmp-price-bank", "a range keeps the rows of a file that is up to date"
    price_bank(s3, "THIN", DAYS[:-1])                             # not in Tuesday's whole-market file: it did not trade
    assert ask("https://api.polygon.io/v2/aggs/ticker/THIN/prev")["results"][0]["c"] == 105, "no row in the day file: the newest it has"
    s3 = fresh()
    price_bank(s3, "MSFT", DAYS[:-1], base=400.0)
    assert ask("https://api.polygon.io/v2/aggs/ticker/MSFT/prev")["results"][0]["c"] == 405.0, "no day file: as before"
    assert len(ms._market_cache) <= 9


def test_pairs_indexes_and_coins_have_their_own_shelves_and_utc_days():
    s3 = fresh()
    price_bank(s3, "EURUSD", DAYS, base=1.0)
    price_bank(s3, "^GSPC", DAYS, base=6000.0)
    price_bank(s3, "BTCUSD", DAYS, base=90000.0, root=ms.EXCHANGE_ROOT, written=COIN_WRITTEN)
    d = ask("https://api.massive.com/v2/aggs/ticker/C:EURUSD/range/1/day/2026-11-23/2026-12-01?adjusted=true&sort=asc&limit=50000")
    assert d["ticker"] == "C:EURUSD" and len(d["results"]) == 6 and d["results"][0]["t"] == int(datetime(2026, 11, 23, tzinfo=timezone.utc).timestamp() * 1000)
    d = ask("https://api.polygon.io/v2/aggs/ticker/I:SPX/prev")
    assert d["results"][0]["c"] == 6006.0 and d["results"][0]["T"] == "I:SPX" and "v" not in d["results"][0], "Massive's index bars carry no volume"
    assert d["results"][0]["t"] == int(datetime(2026, 12, 1, 6, tzinfo=timezone.utc).timestamp() * 1000)
    price_bank(s3, "USDJPY", ["2026-11-27", "2026-11-28", "2026-11-29", "2026-11-30"], base=150.0)
    d = ask("https://api.polygon.io/v2/aggs/ticker/C:USDJPY/range/1/day/2026-11-27/2026-11-30")
    assert len(d["results"]) == 3, "no Saturday bar for a pair; Sunday's is kept, as Massive keeps it"
    d = ask("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-30/2026-12-01", LATER)
    assert [r["c"] for r in d["results"]] == [90005.0, 90006.0] and "withheld" not in d["stand_in"]
    assert ask("https://api.polygon.io/v2/aggs/ticker/X:ETHUSD/prev") is None and ask("https://api.polygon.io/v2/aggs/ticker/C:AUDJPY/prev") is None


def test_what_the_warehouse_cannot_answer_truthfully_is_not_answered():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    price_bank(s3, "GONE", ["2026-10-01", "2026-10-02"])
    for url in ("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-24/2026-12-02?adjusted=false",
                "https://api.polygon.io/v2/aggs/ticker/AAPL/range/5/minute/2026-11-24/2026-12-02",
                "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/week/2026-11-24/2026-12-02",
                "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-24/2026-12-02?timestamp=1",
                "https://api.polygon.io/v2/aggs/ticker/NOPE/prev",
                "https://api.polygon.io/v2/aggs/ticker/GONE/prev",
                "https://api.polygon.io/v2/aggs/ticker/GONE/range/1/day/2026-11-01/2026-12-02",
                "https://api.polygon.io/v3/reference/tickers/AAPL", "https://api.polygon.io/v2/reference/news?ticker=AAPL",
                "https://example.com/v2/aggs/ticker/AAPL/prev", "http://api.polygon.io/v2/aggs/ticker/AAPL/prev"):
        assert ask(url) is None, url
    old = ask("https://api.polygon.io/v2/aggs/ticker/GONE/range/1/day/2026-09-25/2026-10-02")
    assert len(old["results"]) == 2, "a window that ended while the series was alive is still answered"


def test_the_whole_market_file_is_the_one_the_warehouse_holds():
    s3 = fresh()
    doc = {"adjusted": True, "queryCount": 2, "results": [{"T": "AAPL", "o": 1, "h": 2, "l": 1, "c": 2, "v": 10, "t": 1}, {"T": "MSFT", "o": 3, "h": 4, "l": 3, "c": 4, "v": 20, "t": 1}],
           "resultsCount": 2, "status": "OK", "stand_in": {"source": "fmp-eod-bulk"}}
    s3.store[ms.GROUPED_KEY % ("2026", "2026-12-01")] = gzip.compress(json.dumps(doc).encode())
    assert ask("https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/2026-12-01?adjusted=true&include_otc=false") == doc
    assert ask("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-11-26?adjusted=true") is None, "a day without a file (a holiday) is not made up"
    assert ask("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/2026-12-01?adjusted=false") is None


def test_a_session_without_a_warehouse_file_is_answered_from_the_sharadar_bank():
    s3 = fresh()
    url = "https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true"
    s3.keep(ms.SHARADAR_DAY_KEYS[0] % ("2026", "2026-11-30"), {"AAPL": [10, 12, 9, 11, 1000, 11, 22], "GONE": [1, 1, 1, 0, 5, 0, 0]})
    s3.keep(ms.SHARADAR_DAY_KEYS[1] % ("2026", "2026-11-30"), {"SPY": [600, 605, 598, 603, 50, 603, 603]})
    got = ask(url % "2026-11-30")
    assert got["stand_in"]["source"] == "sharadar-bank sep+sfp (private backup)" and got["resultsCount"] == 2
    a = {r["T"]: r for r in got["results"]}
    assert (a["AAPL"]["c"], a["AAPL"]["o"], a["AAPL"]["v"]) == (22, 20, 500), "put back to the price as traded (2-for-1 later)"
    assert a["SPY"]["c"] == 603 and "GONE" not in a, "a row without a close is left out"
    assert ms._market_day("2026-11-30")["AAPL"][3] == 22, "the catch-up of a ticker's own file reads the same backup"
    s3.keep(ms.US_EOD_GROUPED_KEY % ("2026", "2026-11-30"), {"results": [{"T": "AAPL", "c": 21.5}, {"T": "B", "c": 1}], "resultsCount": 2})
    assert ask(url % "2026-11-30")["resultsCount"] == 2, "us-eod's own build of the session comes before Sharadar"
    s3.keep(ms.GROUPED_KEY % ("2026", "2026-11-30"), {"results": [{"T": "AAPL", "c": 21}], "resultsCount": 1})
    assert ask(url % "2026-11-30")["resultsCount"] == 1, "the warehouse's own file always comes first"
    assert ask(url % "2026-11-27") is None, "no file anywhere: nothing is made up"


def test_a_stock_snapshot_is_todays_forming_bars_against_the_session_before():
    s3 = fresh()
    s3.store[ms.TODAY_KEY] = gzip.compress(json.dumps({"session": "2026-12-02", "as_of": "2026-12-02T15:45:00+00:00", "rows": {
        "AAPL": [200, 204, 199, 202, 50000, 201.5, 1796226300000], "MSFT": [400, 401, 390, 392, 30000, None, 1796226300000], "TINY": [1, 3, 1, 3, 500, None, 1796226300000],
        "NEW": [10, 11, 9, 10.5, 90000, None, 1796226300000]}}).encode())
    s3.store[ms.GROUPED_KEY % ("2026", "2026-12-01")] = gzip.compress(json.dumps({"results": [
        {"T": "AAPL", "o": 198, "h": 201, "l": 197, "c": 200, "v": 60000}, {"T": "MSFT", "o": 399, "h": 402, "l": 398, "c": 400, "v": 40000}, {"T": "TINY", "o": 1, "h": 1, "l": 1, "c": 1, "v": 100}]}).encode())
    one = ask("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/AAPL?apiKey=K")
    assert one["status"] == "OK" and one["ticker"]["day"] == {"o": 200, "h": 204, "l": 199, "c": 202, "v": 50000}
    assert one["ticker"]["prevDay"]["c"] == 200 and one["ticker"]["todaysChange"] == 2 and one["ticker"]["todaysChangePerc"] == 1.0
    assert one["ticker"]["updated"] == 1796226300000 * 1000000 and "lastTrade" not in one["ticker"] and one["stand_in"]["session"] == "2026-12-02"
    assert ask("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/NOPE") is None
    some = ask("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers?tickers=msft,NEW,NOPE")
    assert [t["ticker"] for t in some["tickers"]] == ["MSFT", "NEW"] and some["count"] == 2 and "prevDay" not in some["tickers"][1]
    every = ask("https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?include_otc=false")
    assert every["count"] == 4
    up = ask("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/gainers")
    down = ask("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/losers")
    assert [t["ticker"] for t in up["tickers"]] == ["AAPL", "MSFT"] and [t["ticker"] for t in down["tickers"]] == ["MSFT", "AAPL"], "a mover traded 10,000 shares and has a session before"


def test_an_option_request_goes_to_the_options_bank():
    s3 = fresh()
    rows = [["SPY261218C00600000", 1.0, 10, 1.2, 12, 0.2, 100, 5, 0.5, 0.01, -0.02, 0.1, 0.03, 1.1, 1.0, 1.3, 0.9, 1.1, "2026-12-01T15:59:00", 1.05]]
    fields = ["o", "bid", "bs", "ask", "as", "iv", "oi", "vol", "delta", "gamma", "theta", "vega", "rho", "theo", "open", "high", "low", "last", "lt", "pc"]
    key = "options-bank/cboe/2026/2026-12-01/SPY.json.gz"
    s3.store[key] = gzip.compress(json.dumps({"symbol": "SPY", "source": "x", "session": "2026-12-01", "captured_at": "2026-12-01T21:40:00+00:00",
                                               "underlying": {"price": 680.0}, "fields": fields, "rows": rows}).encode())
    s3.store[obr.MANIFEST] = gzip.compress(json.dumps({"symbols": {"SPY": {"session": "2026-12-01", "key": key}}}).encode())
    d = ask("https://api.polygon.io/v3/snapshot/options/SPY?limit=250&apiKey=K")
    assert d["results"][0]["details"]["ticker"] == "O:SPY261218C00600000" and ms.STATS["options"] == 1
    d = ask("https://api.polygon.io/v2/aggs/ticker/O:SPY261218C00600000/prev?adjusted=true")
    assert d["results"][0]["v"] == 5
    assert ask("https://api.polygon.io/v3/snapshot/options/QQQ?limit=250") is None, "no chain kept = no answer"


LISTED = [{"ticker": t, "name": t + " Inc.", "market": "stocks", "locale": "us", "primary_exchange": x, "type": k, "active": True}
          for t, k, x in (("AAA", "ETF", "ARCX"), ("AAPL", "CS", "XNAS"), ("BABA", "ADRC", "XNYS"), ("IBM", "CS", "XNYS"), ("MSFT", "CS", "XNAS"), ("ZZZ", "CS", "XNAS"))]


def test_a_ticker_list_is_paged_the_way_massive_pages_it():
    s3 = fresh()
    s3.keep(ms.BANK_ROOT + "tickers-stocks-active/latest.json.gz", LISTED)
    one = ask("https://api.polygon.io/v3/reference/tickers?type=CS&market=stocks&active=true&limit=2&apiKey=K")
    assert [r["ticker"] for r in one["results"]] == ["AAPL", "IBM"] and one["status"] == "OK" and one["count"] == 2
    assert one["next_url"].startswith("https://api.polygon.io/v3/reference/tickers?cursor=jh1.") and "K" not in one["next_url"].split("cursor=")[1][:0] and "apiKey" not in one["next_url"]
    assert one["stand_in"] == {"source": "polygon-bank tickers-stocks-active/latest", "as_of": "2026-12-01", "listed": 4}
    two = ask(one["next_url"] + "&apiKey=K")                      # an engine adds its key to next_url and asks again
    assert [r["ticker"] for r in two["results"]] == ["MSFT", "ZZZ"] and "next_url" not in two
    every = ask("https://api.massive.com/v3/reference/tickers?market=stocks&active=true&limit=1000")
    assert [r["ticker"] for r in every["results"]] == [r["ticker"] for r in LISTED] and "next_url" not in every
    some = ask("https://api.polygon.io/v3/reference/tickers?market=stocks&ticker.gte=B&exchange=XNYS&order=desc")
    assert [r["ticker"] for r in some["results"]] == ["IBM", "BABA"]
    for bad in ("?market=stocks&search=apple", "?type=CS", "?market=stocks&active=false", "?market=stocks&sort=name", "?market=otc", "?market=stocks&cursor=abc", "?market=stocks&limit=x"):
        assert ask("https://api.polygon.io/v3/reference/tickers" + bad) is None, bad
    assert ask("https://api.polygon.io/v3/reference/tickers?market=stocks&_offset=3&limit=2")["results"][0]["ticker"] == "AAA", "the paging field is ours alone"
    s3.keep(ms.SHELF_ROOT + "tickers-stocks-active/latest.json.gz", {"results": LISTED[:2]})      # a top-up bank's list is looked at first
    ms._object_cache.clear()
    top = ask("https://api.polygon.io/v3/reference/tickers?market=stocks")
    assert len(top["results"]) == 2 and top["stand_in"]["source"] == "shelf tickers-stocks-active/latest"
    stale = fresh()
    stale.keep(ms.BANK_ROOT + "tickers-stocks-active/latest.json.gz", LISTED, days_old=ms.REFERENCE_STALE_DAYS + 1)
    assert ask("https://api.polygon.io/v3/reference/tickers?market=stocks") is None, "a list nobody has refreshed for weeks is not an answer"


def test_details_are_the_banked_ones_with_a_market_cap_worked_from_the_newest_close():
    s3 = fresh()
    s3.keep(ms.BANK_ROOT + "ticker-details/AAPL.json.gz", {"request_id": "r", "status": "OK", "results": {
        "ticker": "AAPL", "name": "Apple Inc.", "market": "stocks", "type": "CS", "market_cap": 1.0, "weighted_shares_outstanding": 100, "share_class_shares_outstanding": 90}}, days_old=4)
    s3.keep(ms.BANK_ROOT + "ticker-details/OLD.json.gz", {"status": "OK", "results": {"ticker": "OLD", "market": "stocks", "market_cap": 5.0, "weighted_shares_outstanding": 10}}, days_old=4)
    s3.keep(ms.BANK_ROOT + "ticker-details/BRK.B.json.gz", {"status": "OK", "results": {"ticker": "BRK.B", "market": "stocks", "market_cap": 7.0, "share_class_shares_outstanding": 3}})
    s3.keep(ms.BANK_ROOT + "ticker-details/SPY.json.gz", {"status": "OK", "results": {"ticker": "SPY", "market": "stocks", "type": "ETF", "share_class_shares_outstanding": 1000}})
    s3.store[ms.TODAY_KEY] = gzip.compress(json.dumps({"session": "2026-12-02", "rows": {"AAPL": [200, 204, 199, 202, 50000], "SPY": [600, 601, 599, 600, 9000]}}).encode())
    s3.store[ms.GROUPED_KEY % ("2026", "2026-12-01")] = gzip.compress(json.dumps({"results": [{"T": "BRK.B", "o": 1, "h": 1, "l": 1, "c": 500, "v": 9}]}).encode())
    got = ask("https://api.polygon.io/v3/reference/tickers/AAPL?apiKey=K")
    assert got["status"] == "OK" and got["results"]["name"] == "Apple Inc." and got["results"]["market_cap"] == 20200.0
    assert got["stand_in"] == {"source": "polygon-bank ticker-details", "as_of": "2026-11-28", "market_cap": "shares outstanding as banked x the close of 2026-12-02"}
    assert ask("https://api.polygon.io/v3/reference/tickers/brk.b")["results"]["market_cap"] == 1500.0, "the newest whole-market file when the forming file has no bar"
    old = ask("https://api.polygon.io/v3/reference/tickers/OLD")
    assert old["results"]["market_cap"] == 5.0 and old["stand_in"]["market_cap"] == "as banked", "no close on file: the banked figure, said to be so"
    fund = ask("https://api.polygon.io/v3/reference/tickers/SPY")
    assert "market_cap" not in fund["results"] and fund["stand_in"] == {"source": "polygon-bank ticker-details", "as_of": "2026-12-01"}, "Massive gives a fund no market cap: none is made"
    for bad in ("AAPL?date=2024-01-02", "NOPE", "types", "AAPL/events"):
        assert ask("https://api.polygon.io/v3/reference/tickers/" + bad) is None, bad
    aged = fresh()
    aged.keep(ms.BANK_ROOT + "ticker-details/AAPL.json.gz", {"status": "OK", "results": {"ticker": "AAPL", "market": "stocks"}}, days_old=ms.REFERENCE_STALE_DAYS + 1)
    assert ask("https://api.polygon.io/v3/reference/tickers/AAPL") is None


def test_related_companies_are_the_banked_answer():
    s3 = fresh()
    s3.keep(ms.BANK_ROOT + "related-companies/NVDA.json.gz", {"request_id": "r", "results": [{"ticker": "AMD"}, {"ticker": "TSM"}], "status": "OK", "ticker": "NVDA"}, days_old=30)
    got = ask("https://api.polygon.io/v1/related-companies/NVDA?apiKey=K")
    assert got["results"] == [{"ticker": "AMD"}, {"ticker": "TSM"}] and got["ticker"] == "NVDA" and got["stand_in"]["source"] == "polygon-bank related-companies"
    assert ask("https://api.polygon.io/v1/related-companies/NOPE") is None


DIVS = [{"ticker": "KO", "ex_dividend_date": d, "pay_date": d[:8] + "28", "cash_amount": c, "dividend_type": k, "frequency": 4, "currency": "USD"}
        for d, c, k in (("2025-03-14", 0.51, "CD"), ("2025-06-13", 0.51, "CD"), ("2025-09-15", 0.51, "CD"), ("2025-12-01", 0.51, "CD"), ("2026-03-13", 0.53, "CD"), ("2026-06-12", 2.0, "SC"))]


def test_dividends_and_splits_are_a_tickers_whole_history_or_no_answer():
    s3 = fresh()
    url = "https://api.polygon.io/v3/reference/dividends?ticker=KO"
    s3.keep(ms.BANK_ROOT + "dividends/2026-06.json.gz", [DIVS[-1]])
    assert ask(url + "&limit=20") is None, "the bank's monthly files are not a ticker's history: no shelf file, no answer"
    s3.keep(ms.SHELF_ROOT + "dividends/KO.json.gz", {"ticker": "KO", "complete": True, "sources": ["polygon-bank dividends", "fmp dividends-calendar"], "results": list(reversed(DIVS))})
    ms._object_cache.clear()
    got = ask(url + "&limit=20&order=desc&sort=ex_dividend_date&apiKey=K")
    assert [r["ex_dividend_date"] for r in got["results"]] == [r["ex_dividend_date"] for r in reversed(DIVS)] and "next_url" not in got and got["status"] == "OK"
    assert got["stand_in"] == {"source": "shelf dividends", "as_of": "2026-12-01", "built_from": ["polygon-bank dividends", "fmp dividends-calendar"]}
    page = ask(url + "&limit=4")
    assert [r["ex_dividend_date"] for r in page["results"]] == ["2026-06-12", "2026-03-13", "2025-12-01", "2025-09-15"], "newest first unless asked otherwise"
    rest = ask(page["next_url"] + "&apiKey=K")
    assert [r["ex_dividend_date"] for r in rest["results"]] == ["2025-06-13", "2025-03-14"] and "next_url" not in rest
    assert [r["cash_amount"] for r in ask(url + "&ex_dividend_date.gte=2025-12-01&order=asc&limit=1000&dividend_type=CD")["results"]] == [0.51, 0.53]
    assert [r["cash_amount"] for r in ask(url + "&sort=cash_amount&limit=2")["results"]] == [2.0, 0.53]
    for bad in ("&cash_amount=0.51", "&sort=ticker", "&limit=0x", ""):
        assert (ask(url + bad) is None) == bool(bad), bad
    assert ask("https://api.polygon.io/v3/reference/dividends?limit=5") is None and ask("https://api.polygon.io/v3/reference/dividends?ticker=PEP") is None
    s3.keep(ms.SHELF_ROOT + "dividends/PEP.json.gz", {"ticker": "PEP", "complete": False, "results": DIVS[:1]})
    s3.keep(ms.SHELF_ROOT + "splits/KO.json.gz", {"ticker": "KO", "complete": True, "sources": ["polygon-bank splits"], "results": [
        {"ticker": "KO", "execution_date": "2012-08-13", "split_from": 1, "split_to": 2}, {"ticker": "KO", "execution_date": "1996-05-13", "split_from": 1, "split_to": 2}]})
    ms._object_cache.clear()
    assert ask("https://api.polygon.io/v3/reference/dividends?ticker=PEP") is None, "a history not marked whole is not handed out as one"
    sp = ask("https://api.polygon.io/v3/reference/splits?ticker=KO&limit=1000&apiKey=K")
    assert [r["execution_date"] for r in sp["results"]] == ["2012-08-13", "1996-05-13"] and sp["stand_in"]["source"] == "shelf splits"
    assert ask("https://api.polygon.io/v3/reference/splits?ticker=KO&dividend_type=CD") is None


def test_the_whole_market_coin_and_currency_files_are_the_days_own_file():
    s3 = fresh()
    doc = {"adjusted": True, "queryCount": 2, "results": [{"T": "X:BTCUSD", "o": 1, "h": 2, "l": 1, "c": 2, "v": 10, "t": 1}, {"T": "X:ETHUSD", "c": 4, "v": 20, "t": 1}], "resultsCount": 2, "status": "OK"}
    s3.keep(ms.BANK_ROOT + "grouped-crypto/2026/2026-12-01.json.gz", doc)
    got = ask("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-12-01?adjusted=true&apiKey=K")
    assert got["results"] == doc["results"] and got["status"] == "OK" and got["stand_in"] == {"source": "polygon-bank grouped-crypto", "as_of": "2026-12-01"}
    assert ask("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-11-30?adjusted=true") is None, "a day nobody kept is not made up"
    assert ask("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/2026-12-01?adjusted=false") is None
    assert ask("https://api.polygon.io/v2/aggs/grouped/locale/global/market/fx/2026-12-01") is None
    s3.keep(ms.SHELF_ROOT + "grouped-fx/2026/2026-12-01.json.gz", {"results": [{"T": "C:EURUSD", "c": 1.1, "v": 5, "t": 1}], "status": "OK"})
    ms._object_cache.clear()                                      # a miss is remembered for ten minutes
    assert ask("https://api.massive.com/v2/aggs/grouped/locale/global/market/fx/2026-12-01")["stand_in"]["source"] == "shelf grouped-fx"
    assert ms.STATS["grouped"] == 2 and ms.STATS["reference"] == 0


def test_bars_as_traded_are_the_adjusted_rows_times_the_splits_after_each_day():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    price_bank(s3, "EURUSD", DAYS, base=1.0)
    url = "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-23/2026-12-02?adjusted=false&limit=5"
    assert ask(url) is None, "no split history on the shelf: no answer"
    s3.keep(ms.SHELF_ROOT + "splits/AAPL.json.gz", {"ticker": "AAPL", "complete": True, "results": [
        {"execution_date": "2027-01-15", "split_from": 1, "split_to": 2},          # not yet happened to these rows
        {"execution_date": "2026-11-27", "split_from": 1, "split_to": 4},
        {"execution_date": "2020-08-31", "split_from": 1, "split_to": 4}]})         # before every row asked for
    ms._object_cache.clear()
    got = ask(url.replace("limit=5", "limit=50"))
    adj = ask(url.replace("adjusted=false&limit=5", "adjusted=true&limit=50"))
    assert got["adjusted"] is False and adj["adjusted"] is True and got["stand_in"]["source"] == "fmp-price-bank x splits"
    days = [datetime.fromtimestamp(r["t"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d") for r in got["results"]]
    assert days == DAYS and [r["t"] for r in got["results"]] == [r["t"] for r in adj["results"]]
    for day, raw, a in zip(days, got["results"], adj["results"]):
        f = 4 if day < "2026-11-27" else 1
        assert (raw["o"], raw["h"], raw["l"], raw["c"], raw["v"]) == (a["o"] * f, a["h"] * f, a["l"] * f, a["c"] * f, a["v"] / f), day
    one = ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-25/2026-11-25?adjusted=false&limit=5")
    assert one["resultsCount"] == 1 and one["results"][0]["c"] == 4 * 103, "the day before the split, at the price it traded"
    assert ask("https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-28/2026-11-29?adjusted=false&limit=5")["resultsCount"] == 0, "a weekend is an empty answer, not a refusal"
    assert ask("https://api.polygon.io/v2/aggs/ticker/AAPL/prev?adjusted=false")["results"][0]["c"] == 106
    assert ask("https://api.polygon.io/v2/aggs/ticker/C:EURUSD/range/1/day/2026-11-23/2026-12-02?adjusted=false")["resultsCount"] > 0, "a pair has no splits"
    for bad in ({"ticker": "AAPL", "complete": False, "results": []}, {"ticker": "MSFT", "complete": True, "results": []},
                {"ticker": "AAPL", "complete": True, "results": [{"execution_date": "2026-11-27", "split_from": 0, "split_to": 4}]},
                {"ticker": "AAPL", "complete": True, "results": [{"execution_date": "soon", "split_from": 1, "split_to": 4}]}):
        s3.keep(ms.SHELF_ROOT + "splits/AAPL.json.gz", bad)
        ms._object_cache.clear()
        assert ask(url) is None, bad
    s3.keep(ms.SHELF_ROOT + "splits/AAPL.json.gz", {"ticker": "AAPL", "complete": True, "results": [{"execution_date": "2026-11-30", "split_from": 10, "split_to": 1}]})
    ms._object_cache.clear()
    back = ask(url.replace("limit=5", "limit=50"))["results"]
    assert back[0]["c"] == 10.1 and back[0]["v"] == 10000 and back[-1]["c"] == 106, "a reverse split: ten old shares for one"
    s3.keep(ms.SHELF_ROOT + "splits/AAPL.json.gz", {"ticker": "AAPL", "complete": True, "results": []})
    ms._object_cache.clear()
    assert ask(url.replace("limit=5", "limit=50"))["results"] == adj["results"], "never split: as traded is as kept"


def test_a_month_is_its_days_put_together():
    s3 = fresh()
    days = ["2026-10-29", "2026-10-30", "2026-11-02", "2026-11-03", "2026-11-30", "2026-12-01"]
    price_bank(s3, "SPY", days)
    price_bank(s3, "BTCUSD", days, root=ms.EXCHANGE_ROOT)
    got = ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/month/2026-11-15/2026-12-31?adjusted=true&sort=desc&limit=5000&apiKey=K")
    dec, nov = got["results"]
    assert got["resultsCount"] == 2 and got["stand_in"]["source"] == "fmp-price-bank, days put together"
    assert (nov["o"], nov["h"], nov["l"], nov["c"], nov["v"]) == (102, 106, 101, 105, 1002 + 1003 + 1004), "the window is widened to the whole month"
    assert (dec["o"], dec["h"], dec["l"], dec["c"], dec["v"]) == (105, 107, 104, 106, 1005), "the running month is its days so far"
    assert nov["t"] == ms._midnight_ms("2026-11-01", "stock") and dec["t"] == ms._midnight_ms("2026-12-01", "stock")
    all_ = ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/month/1990-01-01/2026-12-31?adjusted=true&sort=asc&limit=2")
    assert [r["c"] for r in all_["results"]] == [102, 105], "oldest first, cut at the limit"
    for url in ("https://api.polygon.io/v2/aggs/ticker/SPY/range/2/month/2026-01-01/2026-12-31", "https://api.polygon.io/v2/aggs/ticker/SPY/range/1/quarter/2026-01-01/2026-12-31",
                "https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/month/2026-01-01/2026-12-31"):
        assert ask(url) is None, url


def test_a_coins_volume_is_coins_as_massives_is():
    s3 = fresh()
    price_bank(s3, "BTCUSD", DAYS, base=50000.0, root=ms.EXCHANGE_ROOT)        # the sources keep a coin's dollars traded
    got = ask("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-23/2026-12-02")
    assert got["results"][0]["c"] == 50001.0 and got["results"][0]["v"] == round(1000 / 50001.0, 6)
    assert "NOT at the level of Massive's venues" in got["stand_in"]["volume"], "without a factor the answer says what its volume is not"
    price_bank(s3, "SPY", DAYS)
    spy = ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/2026-11-23/2026-12-02")
    assert spy["results"][0]["v"] == 1000 and "volume" not in spy["stand_in"], "a stock's volume is shares, as kept"


def test_a_coins_volume_sits_at_the_level_of_massives_venues():
    """The coin bank's factor (Massive's venues over the worldwide figure) is applied to every bar of the coin, and said."""
    table = {"schema": "coin-volume-scale.v1", "market": {"k": 0.03, "coins": 300},
             "coins": {"BTCUSD": {"k": 0.04, "days": 28, "from": "2026-11-01", "through": "2026-11-30"}, "BADUSD": {"k": 99.0}, "NEGUSD": {"k": -1}}}
    s3 = fresh()
    s3.keep(ms.SCALE_KEY, table)
    for sym in ("BTCUSD", "NEWUSD", "BADUSD"):
        price_bank(s3, sym, DAYS, base=50000.0, root=ms.EXCHANGE_ROOT, written=COIN_WRITTEN)
    btc = ask("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-23/2026-12-02")
    assert btc["results"][0]["v"] == round(1000 * 0.04 / 50001.0, 6) and btc["results"][0]["c"] == 50001.0, "its own factor; the prices untouched"
    assert "times 0.04 (its own factor)" in btc["stand_in"]["volume"]
    new = ask("https://api.polygon.io/v2/aggs/ticker/X:NEWUSD/range/1/day/2026-11-23/2026-12-02")
    assert new["results"][0]["v"] == round(1000 * 0.03 / 50001.0, 6) and "the market's factor" in new["stand_in"]["volume"], "a coin with none gets the market's"
    bad = ask("https://api.polygon.io/v2/aggs/ticker/X:BADUSD/range/1/day/2026-11-23/2026-12-02")
    assert bad["results"][0]["v"] == round(1000 * 0.03 / 50001.0, 6), "a factor that cannot be a venue share is not used: the market's is"
    prev = ask("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/prev", LATER)
    last = [r for r in btc["results"] if r["c"] == prev["results"][0]["c"]]
    assert last and prev["results"][0]["v"] == last[0]["v"], "the previous day is the same series"
    assert ms._coin_scale("BTCUSD") == (0.04, "its own") and ms._coin_scale("NEGUSD") == (0.03, "the market's")
    price_bank(s3, "SPY", DAYS)
    price_bank(s3, "EURUSD", DAYS, base=1.0)
    assert ask("https://api.polygon.io/v2/aggs/ticker/SPY/range/1/day/2026-11-23/2026-12-02")["results"][0]["v"] == 1000, "stocks are not touched"
    assert ask("https://api.polygon.io/v2/aggs/ticker/C:EURUSD/range/1/day/2026-11-23/2026-12-02")["results"][0].get("v") in (1000, None), "nor pairs"
    # both ends name the same object and refuse the same figures
    bank = open(os.path.join(ROOT, "aws", "lambdas", "justhodl-exchange-bars", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(ROOT, "aws", "lambdas", "justhodl-exchange-bars", "source", "xb_build.py"), encoding="utf-8").read()
    assert ms.SCALE_KEY == "data/warm/massive-standin/_index/coin-volume-scale.json.gz" and 'SCALE = SHELF + "_index/coin-volume-scale.json.gz"' in bank
    assert ms.SCALE_MAX == 5.0 and "SCALE_MAX = 5.0" in pure
    s3 = fresh()
    s3.store[ms.SCALE_KEY] = b"not json"
    price_bank(s3, "BTCUSD", DAYS, base=50000.0, root=ms.EXCHANGE_ROOT)
    assert ask("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/1/day/2026-11-23/2026-12-02")["results"][0]["v"] == round(1000 / 50001.0, 6), "a table that cannot be read changes nothing"


def news_row(symbol, when, url, title, text="said so"):
    return {"symbol": symbol, "publishedDate": when, "publisher": "as FMP names it", "title": title, "image": "https://images.example/x.png", "site": "x", "text": text, "url": url}


def test_news_is_the_three_publishers_massive_carries_from_the_banked_days():
    s3 = fresh()
    news = "https://api.polygon.io/v2/reference/news"
    assert ask(news + "?limit=5") is None, "no banked day: no answer"
    apple = "https://www.zacks.com/stock/news/1/apple-a"
    s3.keep(ms.NEWS_ROOT + "news-stock-latest/2026-12-01.json.gz", [
        news_row("NVDA", "2026-12-01 16:00:00", "https://www.fool.com/investing/2026/12/01/nvda/", "Nvidia N"),
        news_row("AAPL", "2026-12-01 09:30:00", apple, "Apple A", "about apple"), news_row("MSFT", "2026-12-01 09:30:00", apple, "Apple A"),
        news_row("TSLA", "2026-12-01 12:00:00", "https://seekingalpha.com/article/1", "another publisher"),
        news_row("AMD", "not a time", "https://www.zacks.com/stock/news/2/amd", "no stamp")])
    s3.keep(ms.NEWS_ROOT + "news-press-releases-latest/2026-12-01.json.gz", [
        news_row("KO", "2026-11-30 08:00:00", "https://www.globenewswire.com/news-release/2026/11/30/1/ko.html", "Coca-Cola K"),
        news_row(None, "2026-12-01 17:00:00", "https://www.globenewswire.com/news-release/2026/12/01/2/nobody.html", "tied to no company")])
    s3.keep(ms.NEWS_ROOT + "news-stock-latest/2026-11-29.json.gz", [
        news_row("AAPL", "2026-11-28 12:00:00", "https://www.zacks.com/stock/news/0/apple-old", "Apple old"), news_row("AAPL", "2026-12-01 09:30:00", apple, "Apple A")])
    ms._news_cache.clear()
    page = ask(news + "?limit=2&order=desc&sort=published_utc&apiKey=K")
    assert [a["title"] for a in page["results"]] == ["Nvidia N", "Apple A"] and page["count"] == 2 and page["status"] == "OK"
    a = page["results"][1]
    assert a["published_utc"] == "2026-12-01T14:30:00Z", "FMP's stamp is New York's clock"
    assert a["tickers"] == ["AAPL", "MSFT"] and a["publisher"] == {"name": "Zacks Investment Research", "homepage_url": "https://www.zacks.com/"}
    assert a["article_url"] == apple and a["description"] == "about apple" and a["keywords"] == [] and a["insights"] == [] and len(a["id"]) == 64
    assert page["stand_in"]["source"] == "fmp news bank" and page["stand_in"]["newest_day_kept"] == "2026-12-01" and page["stand_in"]["not_carried"] == ["insights", "keywords", "author"]
    rest = ask(page["next_url"] + "&apiKey=K")
    assert [x["title"] for x in rest["results"]] == ["Coca-Cola K", "Apple old"] and "next_url" not in rest, "one article once, however many days kept it"
    assert [x["title"] for x in ask(news + "?ticker=AAPL&limit=8&order=desc&sort=published_utc")["results"]] == ["Apple A", "Apple old"]
    assert [x["title"] for x in ask(news + "?ticker=MSFT")["results"]] == ["Apple A"] and ask(news + "?ticker=TSLA")["results"] == []
    assert [x["title"] for x in ask(news + "?limit=200&order=desc&sort=published_utc&published_utc.gte=2026-12-01")["results"]] == ["Nvidia N", "Apple A"]
    assert [x["title"] for x in ask(news + "?order=asc&limit=1000")["results"]] == ["Apple old", "Coca-Cola K", "Apple A", "Nvidia N"]
    for bad in ("?sort=title", "?order=sideways", "?ticker=aapl$", "?published_utc.gte=soon", "?search=apple", "?limit=many"):
        assert ask(news + bad) is None, bad
    s3 = fresh()
    s3.keep(ms.NEWS_ROOT + "news-stock-latest/2026-11-27.json.gz", [news_row("AAPL", "2026-11-27 09:30:00", apple, "Apple A")])
    assert ask(news + "?limit=5") is None, "the feed stopped five days ago: not the news"


class Net:
    """What the network would do: answer, or refuse with a status."""
    def __init__(self, status=200):
        self.status, self.calls = status, []

    def open(self, opener, fullurl, data=None, timeout=None):
        url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else fullurl
        self.calls.append(url)
        if self.status != 200:
            raise urllib.error.HTTPError(url, self.status, "refused", None, io.BytesIO(b'{"status":"NOT_AUTHORIZED"}'))
        return io.BytesIO(b'{"live": true}')


def hooked(net):
    ms.uninstall()
    true_open = urllib.request.OpenerDirector.open
    urllib.request.OpenerDirector.open = net.open
    ms.install()
    return true_open


def unhook(true_open):
    ms.uninstall()
    urllib.request.OpenerDirector.open = true_open


BARS = "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/2026-11-24/2026-12-02?adjusted=true&apiKey=SECRETKEY"


def test_while_massive_answers_nothing_changes():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    net = Net(200)
    true_open = hooked(net)
    try:
        opener = urllib.request.build_opener()
        assert json.loads(opener.open(BARS).read()) == {"live": True} and net.calls == [BARS]
        assert json.loads(opener.open(urllib.request.Request("https://example.com/x")).read()) == {"live": True}
        assert s3.gets == [ms.SWITCH_KEY] and ms.STATS["stood_in"] == 0 and ms.STATS["asked"] == 1, "one look at the switch, nothing else"
        assert not any(k.startswith(ms.FMP_ROOT) for k in s3.gets), "the warehouse is not read while Massive answers"
    finally:
        unhook(true_open)


def test_a_request_to_another_host_never_reads_the_switch():
    s3 = fresh()
    net = Net(200)
    true_open = hooked(net)
    try:
        urllib.request.build_opener().open("https://financialmodelingprep.com/stable/quote?symbol=AAPL")
        urllib.request.build_opener().open(urllib.request.Request("https://api.polygon.io/v2/x", data=b"{}"))       # a POST is not ours
        assert s3.gets == [] and ms.STATS["asked"] == 0
    finally:
        unhook(true_open)


def test_when_massive_refuses_the_warehouse_answers_and_other_failures_stay_failures():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    for status in (401, 402, 403):
        net = Net(status)
        true_open = hooked(net)
        try:
            resp = urllib.request.build_opener().open(urllib.request.Request(BARS, headers={"User-Agent": "x"}), timeout=5)
            d = json.loads(resp.read())
            assert resp.status == 200 and d["stand_in"]["source"] == "fmp-price-bank" and len(d["results"]) == 5 and net.calls == [BARS]
            assert "SECRETKEY" not in resp.geturl() and resp.headers["X-JH-Source"] == "warehouse-stand-in"
        finally:
            unhook(true_open)
    for status in (404, 429, 500, 503):
        net = Net(status)
        true_open = hooked(net)
        try:
            urllib.request.build_opener().open(BARS)
            raise AssertionError("answered a %s" % status)
        except urllib.error.HTTPError as exc:
            assert exc.code == status
        finally:
            unhook(true_open)
    net = Net(403)
    true_open = hooked(net)
    try:
        urllib.request.build_opener().open("https://api.polygon.io/v2/reference/news?ticker=AAPL&apiKey=SECRETKEY")
        raise AssertionError("answered")
    except urllib.error.HTTPError as exc:
        assert exc.code == 403, "what the warehouse does not hold stays the provider's refusal"
    finally:
        unhook(true_open)


def test_switched_off_massive_is_never_asked():
    s3 = fresh("off")
    price_bank(s3, "AAPL", DAYS)
    net = Net(200)
    true_open = hooked(net)
    try:
        d = json.loads(urllib.request.build_opener().open(BARS).read())
        assert d["stand_in"]["source"] == "fmp-price-bank" and net.calls == []
        try:
            urllib.request.build_opener().open("https://api.massive.com/v3/reference/tickers/AAPL?apiKey=SECRETKEY")
            raise AssertionError("answered")
        except urllib.error.HTTPError as exc:
            assert exc.code == 403 and "SECRETKEY" not in exc.url and b"switched off" in exc.read() and net.calls == []
        urllib.request.build_opener().open("https://example.com/still-live")
        assert net.calls == ["https://example.com/still-live"]
    finally:
        unhook(true_open)
    fresh("live")
    price_bank(ms._S3, "AAPL", DAYS)
    net = Net(403)
    true_open = hooked(net)
    try:
        urllib.request.build_opener().open(BARS)
        raise AssertionError("stood in while live")
    except urllib.error.HTTPError as exc:
        assert exc.code == 403
    finally:
        unhook(true_open)
    fresh("garbage")
    assert ms.mode() == "auto"
    os.environ["MASSIVE_STANDIN_MODE"] = "off"
    try:
        assert ms.mode() == "off"
    finally:
        os.environ.pop("MASSIVE_STANDIN_MODE", None)


def test_a_request_named_by_the_leave_rule_is_massives_alone():
    s3 = fresh()
    price_bank(s3, "AAPL", DAYS)
    evidence = lambda: urllib.request.Request(BARS, headers={"Authorization": "Bearer SECRETKEY"})      # noqa: E731
    assert ms.evidence_request(evidence()) and not ms.evidence_request(urllib.request.Request(BARS)) and not ms.evidence_request(BARS)
    for switch in (None, "off"):
        fresh(switch).store.update(s3.store)
        net = Net(403)
        ms.uninstall()
        true_open = urllib.request.OpenerDirector.open
        urllib.request.OpenerDirector.open = net.open
        ms.install(leave=ms.evidence_request)
        try:
            try:
                urllib.request.build_opener().open(evidence(), timeout=5)
                raise AssertionError("a stand-in answer was handed to the evidence lane")
            except urllib.error.HTTPError as exc:
                assert exc.code == 403 and net.calls == [BARS] and ms.STATS["asked"] == 0, "Massive's own refusal, untouched"
            d = json.loads(urllib.request.build_opener().open(BARS, timeout=5).read())
            assert d["stand_in"]["source"] == "fmp-price-bank", "the engine's other requests are still answered"
            ms.install(leave=None)
            assert ms._installed["leave"] is ms.evidence_request, "a second install does not change the rule"
        finally:
            unhook(true_open)
        assert ms._installed["leave"] is None and not ms._installed["done"]
    assert ms.LEAVE_IN == {"justhodl-daily-report-v3": ms.evidence_request}
    true_open, old = urllib.request.OpenerDirector.open, os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        for fn, rule in (("justhodl-daily-report-v3", ms.evidence_request), ("justhodl-ai-chat", None)):
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            ms.install()
            assert ms._installed["leave"] is rule and ms._installed["done"], fn
            ms.uninstall()
    finally:
        ms.uninstall()
        urllib.request.OpenerDirector.open = true_open
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old


def test_warehouse_first_asks_massive_only_for_what_the_warehouse_does_not_hold():
    s3 = fresh("first")
    price_bank(s3, "AAPL", DAYS)
    news = "https://api.polygon.io/v2/reference/news?ticker=AAPL&apiKey=SECRETKEY"
    net = Net(200)
    true_open = hooked(net)
    try:
        d = json.loads(urllib.request.build_opener().open(BARS, timeout=5).read())
        assert d["stand_in"]["source"] == "fmp-price-bank" and net.calls == [], "the warehouse answered: Massive was not asked"
        live = json.loads(urllib.request.build_opener().open(news, timeout=5).read())
        assert live == {"live": True} and net.calls == [news], "what the warehouse does not hold is Massive's, as before"
        assert ms.STATS["first"] == 1 and ms.mode() == "first"
        urllib.request.build_opener().open(news, timeout=5).read()
        assert ms._left == {"/v2/reference/news"} and ms.STATS["sent_on"] == 2, "the kind sent on is named once, by its path alone"
        assert ms._family("https://api.polygon.io/v3/snapshot/options/AAPL/O:AAPL261218C00200000?apiKey=SECRETKEY") == "/v3/snapshot/options/<name>/<name>"
        assert ms._family("https://api.polygon.io/v2/aggs/ticker/X:BTCUSD/range/4/hour/2026-10-01/2026-12-01?apiKey=SECRETKEY") == "/v2/aggs/ticker/<name>/range/4/hour/<day>/<day>"
        assert ms._family("https://api.polygon.io/vX/reference/ipos?apiKey=SECRETKEY") == "/vX/reference/ipos"
    finally:
        unhook(true_open)
    net = Net(403)                                                  # the day the account ends: only the leftovers are refused
    true_open = hooked(net)
    try:
        assert json.loads(urllib.request.build_opener().open(BARS, timeout=5).read())["stand_in"]["source"] == "fmp-price-bank" and net.calls == []
        try:
            urllib.request.build_opener().open(news, timeout=5)
            raise AssertionError("answered")
        except urllib.error.HTTPError as exc:
            assert exc.code == 403 and net.calls == [news]
    finally:
        unhook(true_open)
    # a switch that names functions is for those functions alone
    old = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        for fn, asked in (("justhodl-in-the-first-group", []), ("justhodl-not-yet", [BARS])):
            s3 = fresh()
            price_bank(s3, "AAPL", DAYS)
            s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "only": ["justhodl-in-the-first-group"]}).encode()
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            net = Net(200)
            true_open = hooked(net)
            try:
                urllib.request.build_opener().open(BARS, timeout=5).read()
                assert net.calls == asked and ms.mode() == ("first" if not asked else "auto"), fn
            finally:
                unhook(true_open)
        s3 = fresh()
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "only": "everyone"}).encode()
        assert ms.mode() == "auto", "a list that cannot be read names nobody"
    finally:
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old


def test_an_evidence_lanes_request_is_never_answered_here_whatever_the_mode():
    """A lane that retains a provider's answer as that provider's own bytes gets Massive's answer or Massive's refusal."""
    for agent in ms.EVIDENCE_AGENTS:
        for how in ("first", "off", "auto"):
            s3 = fresh(None if how == "auto" else how)
            price_bank(s3, "AAPL", DAYS)
            net = Net(403 if how == "auto" else 200)            # in auto the test is the refusal: it is not stood in
            true_open = hooked(net)
            try:
                asked = urllib.request.Request(BARS, headers={"User-Agent": agent})
                if how == "auto":
                    try:
                        urllib.request.build_opener().open(asked, timeout=5)
                        raise AssertionError("answered")
                    except urllib.error.HTTPError as exc:
                        assert exc.code == 403, (agent, how)
                else:
                    assert json.loads(urllib.request.build_opener().open(asked, timeout=5).read()) == {"live": True}, (agent, how)
                assert net.calls == [BARS] and ms.STATS["asked"] == 0, (agent, how)
                # the same request under an ordinary name is the warehouse's, in every one of these modes
                plain = urllib.request.Request(BARS, headers={"User-Agent": "justhodl-engine/1.0"})
                assert json.loads(urllib.request.build_opener().open(plain, timeout=5).read())["stand_in"]["source"] == "fmp-price-bank", (agent, how)
            finally:
                unhook(true_open)
    # the names are the ones the lanes really send: a lane renamed there must be renamed here
    lanes = {"JustHodl-SourceEvidence/1.0": ("aws", "lambdas", "justhodl-daily-report-v3", "source", "daily_market_store.py"),
             "JustHodl-native-prices/1.0": ("aws", "lambdas", "justhodl-tradingview", "source", "price_io.py"),
             "JustHodl-ProspectiveResearch/1.0": ("aws", "lambdas", "justhodl-prospective-evaluator", "source", "lambda_function.py")}
    assert set(lanes) == set(ms.EVIDENCE_AGENTS)
    for agent, path in lanes.items():
        src = open(os.path.join(ROOT, *path), encoding="utf-8", errors="replace").read()
        assert "'User-Agent':'%s'" % agent in src.replace("'User-Agent': '", "'User-Agent':'") or "'%s'" % agent in src, agent
    assert ms.evidence_agent(BARS) is False and ms.evidence_agent(urllib.request.Request(BARS)) is False


def test_the_switch_may_leave_named_functions_in_auto():
    old = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        for fn, want in (("justhodl-left-out", "auto"), ("justhodl-anyone-else", "first")):
            s3 = fresh()
            s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "except": ["justhodl-left-out"]}).encode()
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            assert ms.mode() == want, fn
        s3 = fresh()
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "only": ["justhodl-a"], "except": ["justhodl-a"]}).encode()
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-a"
        assert ms.mode() == "auto", "named in both: left out"
        s3 = fresh()
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "except": "justhodl-a"}).encode()
        assert ms.mode() == "first", "a list that cannot be read leaves nobody out"
        # a mode of its own: everyone off, one engine still sends on to Massive what the warehouse does not hold (ops 7269:
        # option chains have no stand-in yet, so the engines that ask them stay on "first" while the rest is proven "off")
        for fn, want in (("justhodl-options", "first"), ("justhodl-anyone-else", "off"), ("justhodl-left-out", "auto"), ("justhodl-odd", "off")):
            s3 = fresh()
            s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "off", "except": ["justhodl-left-out"], "modes": {"justhodl-options": "first", "justhodl-odd": "sometimes"}}).encode()
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            assert ms.mode() == want, fn
        s3 = fresh()
        s3.store[ms.SWITCH_KEY] = json.dumps({"massive": "first", "except": ["justhodl-a"], "modes": {"justhodl-a": "off"}}).encode()
        os.environ["AWS_LAMBDA_FUNCTION_NAME"] = "justhodl-a"
        assert ms.mode() == "off", "its own mode is read last"
    finally:
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old


def test_the_shim_installs_it_and_the_banks_never_do():
    src = open(os.path.join(ROOT, "aws", "shared", "polygon_bankfirst.py"), encoding="utf-8").read()
    assert "import massive_standin\n        massive_standin.install()" in src and "massive_standin.uninstall()" in src
    pb.uninstall()                          # an engine imported by an earlier test may have put the doors in place
    true_open = urllib.request.OpenerDirector.open
    true_urlopen = urllib.request.urlopen
    try:
        pb.install()
        assert urllib.request.OpenerDirector.open is ms._open and ms._installed["done"]
        pb.uninstall()
        assert urllib.request.OpenerDirector.open is true_open and urllib.request.urlopen is true_urlopen
        old = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
        for fn in sorted(ms.NEVER_INSTALL_IN):
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            ms.install()
            assert urllib.request.OpenerDirector.open is true_open, fn
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old
        assert pb.NEVER_INSTALL_IN <= ms.NEVER_INSTALL_IN
    finally:
        pb.uninstall()
        urllib.request.OpenerDirector.open = true_open
        urllib.request.urlopen = true_urlopen


def test_it_asks_no_provider_and_prints_no_key():
    src = open(os.path.join(ROOT, "aws", "shared", "massive_standin.py"), encoding="utf-8").read()
    assert "urlopen(" not in src and "financialmodelingprep" not in src and "cboe.com" not in src, "every answer is read from the bucket"
    assert src.count("print(") == 6 and "Massive asked\" % kind" in src and "refused here\" % kind" in src and "_no_key(target)" in src and "\x40" not in src
    assert 'REFUSALS = (401, 402, 403)' in src and 'SWITCH_KEY = "data/warm/polygon-full/_switch.json"' in src


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
