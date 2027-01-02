"""justhodl-reference-shelf offline tests: the directory and Massive's last copies -> the shelf's list and details, a
share count brought to today, what is refused, whole runs, and the stand-in reading what was built.  No network, no AWS.
Rows are made up, in the exact shapes of the warehouse's own.

Run: python3 aws/lambdas/justhodl-reference-shelf/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
NOW = datetime(2026, 12, 2, 4, 20, tzinfo=timezone.utc)


class FakeS3:
    def __init__(self):
        self.store, self.written, self.puts, self.gets = {}, {}, [], []

    def keep(self, key, doc, when=None, raw=False):
        self.store[key] = gzip.compress(doc.encode() if raw else json.dumps(doc).encode())
        self.written[key] = when or NOW - timedelta(hours=5)

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": self.written.get(Key, NOW)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.written[Key] = CLOCK[0]
        self.puts.append(Key)

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        keys = sorted(k for k in self.store if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        out = {"Contents": [{"Key": k, "LastModified": self.written[k], "Size": len(self.store[k])} for k in keys[start:start + 2]]}
        if start + 2 < len(keys):
            out["NextContinuationToken"] = str(start + 2)                    # two a page: the paging is walked
        return out

    def read(self, key):
        raw = self.store[key]
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


FAKE = FakeS3()
CLOCK = [NOW]
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
sys.modules.setdefault("botocore", types.ModuleType("botocore"))
sys.modules.setdefault("botocore.config", types.SimpleNamespace(Config=lambda **k: None))

import rs_build as B                    # noqa: E402
import lambda_function as L             # noqa: E402
import massive_standin as MS            # noqa: E402

L.s3 = FAKE
B.MIN_LISTED = 4                        # the worlds here are a handful of tickers

HEAD = "Nasdaq Traded|Symbol|Security Name|Listing Exchange|Market Category|ETF|Round Lot Size|Test Issue|Financial Status|CQS Symbol|NASDAQ Symbol|NextShares"
DIRECTORY = "\n".join([
    HEAD,
    "Y|AAPL|Apple Inc. - Common Stock|Q|Q|N|100|N|N||AAPL|N",
    "Y|BRK.B|Berkshire Hathaway Inc. Class B Common Stock|N| |N|100|N||BRK.B|BRK.B|N",
    "Y|SPY|SPDR S&P 500 ETF Trust|P| |Y|100|N||SPY|SPY|N",
    "Y|HPE$C|Hewlett Packard Enterprise 7.625% Series C Mandatory Convertible Preferred Stock|N| |N|100|N||HPEpC|HPE-C|N",
    "Y|NEWCO|NewCo Holdings Inc. - Class A Common Stock|Q|G|N|100|N|N||NEWCO|N",
    "Y|ZTEST|NASDAQ TEST STOCK|Q|G|N|100|Y|N||ZTEST|N",
    "File Creation Time: 1202202602:44|||||||||||",
])


def massive_row(t, kind, exchange="XNAS", name=None):
    return {"ticker": t, "name": name or t + " Inc.", "market": "stocks", "locale": "us", "primary_exchange": exchange, "type": kind, "active": True,
            "currency_name": "usd", "cik": "0000000001", "composite_figi": "BBG000000001", "share_class_figi": "BBG000000002", "last_updated_utc": "2026-12-01T07:09:51Z"}


def massive_details(t, kind, w=None, c=None, cap=None):
    res = dict(massive_row(t, kind), ticker_root=t, round_lot=100, list_date="1990-01-02")
    res.pop("last_updated_utc")
    if w:
        res["weighted_shares_outstanding"] = w
    if c:
        res["share_class_shares_outstanding"] = c
    if cap:
        res["market_cap"] = cap
    return {"request_id": "abc", "results": res, "status": "OK"}


def filed(*obs):
    return {"ticker": "X", "cik": "0000000001", "concepts": {"shares_outstanding": [{"val": v, "end": end, "filed": day, "form": form, "fy": 2026, "fp": "Q3", "accession": "a", "concept_used": "CommonStockSharesOutstanding"}
                                                                                    for v, end, day, form in obs]}}


def world(list_written=None, details_written=None):
    """A warehouse of five listings as Massive last described them."""
    FAKE.store.clear(), FAKE.written.clear(), FAKE.puts.clear(), FAKE.gets.clear()
    MS._object_cache.clear()
    CLOCK[0] = NOW
    rows = [massive_row("AAPL", "CS"), massive_row("BRK.B", "CS", "XNYS"), massive_row("SPY", "ETF", "ARCX"), massive_row("HPEpC", "PFD", "XNYS"), massive_row("OLDCO", "CS")]
    FAKE.keep(L.BANK + L.LIST, {"results": rows, "status": "OK"}, list_written or NOW - timedelta(hours=8))
    when = details_written or NOW - timedelta(days=4)
    FAKE.keep(L.BANK + "ticker-details/AAPL.json.gz", massive_details("AAPL", "CS", 1000, 1000, 250000.0), when)
    FAKE.keep(L.BANK + "ticker-details/BRK.B.json.gz", massive_details("BRK.B", "CS", 2000, 1300, 900000.0), when)
    FAKE.keep(L.BANK + "ticker-details/SPY.json.gz", massive_details("SPY", "ETF", None, 500), when)
    FAKE.keep(L.BANK + "ticker-details/HPEpC.json.gz", massive_details("HPEpC", "PFD"), when)
    FAKE.keep(L.BANK + "ticker-details/OLDCO.json.gz", massive_details("OLDCO", "CS", 300, 300, 3000.0), when)
    FAKE.keep(L.DIRECTORY, DIRECTORY, NOW - timedelta(hours=2), raw=True)
    return rows


def run(event=None, at=None):
    CLOCK[0] = at or NOW

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return CLOCK[0]
    L.datetime = Clock
    try:
        FAKE.puts.clear()
        return L.lambda_handler(event or {}, None)
    finally:
        L.datetime = datetime


# ----------------------------------------------------------------------------------------------- the pure half
def test_the_directory_is_read_in_massives_spelling_and_a_test_issue_is_left_out():
    d = B.directory(DIRECTORY)
    assert sorted(d) == ["AAPL", "BRK.B", "HPEpC", "NEWCO", "SPY"], "the tape's symbol where there is one; no test issue; no footer"
    assert d["SPY"] == {"name": "SPDR S&P 500 ETF Trust", "etf": True, "exchange": "P"} and d["AAPL"]["exchange"] == "Q"
    assert B.directory("") == {} and B.directory("Symbol|Name\nA|B") == {}, "a file without the columns is not the directory"


def test_a_new_listings_type_is_told_from_the_flag_and_the_name():
    for name, etf, kind in (("SPDR S&P 500 ETF Trust", True, "ETF"), ("iPath Select MLP ETN", True, "ETN"), ("Apple Inc. - Common Stock", False, "CS"),
                            ("Acme Acquisition Corp. - Warrant", False, "WARRANT"), ("Acme Acquisition Corp. - Units", False, "UNIT"), ("Acme Corp. - Rights", False, "RIGHT"),
                            ("Banco Sample S.A. American Depositary Shares", False, "ADRC"), ("Sample Inc. 7.625% Series C Cumulative Preferred Stock", False, "PFD"),
                            ("Sample Corp. 6.5% Senior Notes due 2031", False, "SP"), ("Sample Municipal Income Fund Common Stock", False, "FUND"),
                            ("Northern Trust Corporation - Common Stock", False, "CS")):
        assert B.kind_by_name(name, etf) == kind, (name, B.kind_by_name(name, etf))
    row = B.list_row("NEWCO", {"name": "NewCo Holdings Inc. - Class A Common Stock", "etf": False, "exchange": "Q"}, "2026-12-02T02:44:00+00:00")
    assert row == {"ticker": "NEWCO", "name": "NewCo Holdings Inc. - Class A Common Stock", "market": "stocks", "locale": "us", "type": "CS", "active": True, "currency_name": "usd",
                   "stand_in_source": "nasdaqtrader symbol directory", "primary_exchange": "XNAS", "last_updated_utc": "2026-12-02T02:44:00+00:00"}
    assert "primary_exchange" not in B.list_row("X", {"name": "X", "etf": False, "exchange": "F"}, None), "an exchange letter Massive gives no code for is not given one"


def test_no_identifier_is_kept():
    row = B.plain(massive_row("AAPL", "CS"))
    assert not ({"cik", "composite_figi", "share_class_figi"} & set(row)) and row["ticker"] == "AAPL" and row["type"] == "CS"
    doc = B.details(massive_details("AAPL", "CS", 1000, 1000, 5.0)["results"], None)
    assert "cik" not in json.dumps(doc) and "figi" not in json.dumps(doc) and doc["results"]["weighted_shares_outstanding"] == 1000


def test_the_list_is_massives_while_it_feeds_the_bank_and_the_directorys_after():
    rows = world()
    listing = B.directory(DIRECTORY)
    alive, account = B.the_list(rows, [], listing, False, None)
    assert [r["ticker"] for r in alive] == ["AAPL", "BRK.B", "HPEpC", "OLDCO", "SPY"] and account["from"] == "massive" and "cik" not in alive[0]
    assert account["beside_the_directory"] == {"on_both": 4, "only_massive": 1, "only_directory": 1, "type_rule_agrees": 4, "exchange_agrees": 4}
    after, account = B.the_list(rows, [], listing, True, "2026-12-02T02:44:00+00:00")
    assert [r["ticker"] for r in after] == ["AAPL", "BRK.B", "HPEpC", "NEWCO", "SPY"], "who is listed is the directory's word"
    assert account["rows_massive_gave"] == 4 and account["new_e_g"] == ["NEWCO"] and account["gone_e_g"] == ["OLDCO"] and after[0]["name"] == "AAPL Inc."
    assert after[3]["stand_in_source"] == "nasdaqtrader symbol directory" and after[3]["type"] == "CS"
    kept = dict(after[3], name="as first given")
    again, account = B.the_list(rows, after[:3] + [kept] + after[4:], listing, True, "later")
    assert again[3]["name"] == "as first given" and account["rows_the_directory_gave_earlier"] == 1 and account["new_from_the_directory"] == 0 and account["gone"] == 0


def test_a_bad_read_makes_no_list():
    rows = [{"ticker": "T%d" % i} for i in range(6)]
    assert B.check_list(rows, 6, False, None, 0) == [] and B.check_list(rows, None, True, 1, 0) == []
    assert "under" in B.check_list(rows[:3], None, False, 0, 0)[0]
    assert "moved from 12 to 6" in B.check_list(rows, 12, False, 0, 0)[0]
    assert "last written 9 days ago" in B.check_list(rows, 6, True, 9, 0)[0] and "last written None" in B.check_list(rows, 6, True, None, 0)[0]
    assert "1 tickers left the directory" in B.check_list(rows, 6, True, 1, 1)[0]
    assert B.frozen(date(2026, 11, 28), date(2026, 12, 2)) and not B.frozen(date(2026, 11, 29), date(2026, 12, 2)) and B.frozen(None, date(2026, 12, 2))


def test_splits_come_from_both_banks_once():
    massive = [[{"ticker": "AAA", "execution_date": "2026-11-10", "split_from": 1, "split_to": 4}, {"ticker": "BBB", "execution_date": "2026-11-20", "split_from": 35, "split_to": 1}]]
    fmp = [[{"symbol": "AAA", "date": "2026-11-11", "numerator": 4, "denominator": 1}, {"symbol": "BRK-B", "date": "2026-12-01", "numerator": 3, "denominator": 2},
            {"symbol": "BAD", "date": "2026-12-01", "numerator": 0, "denominator": 1}]]
    got = B.splits_of(massive, fmp)
    assert got == {"AAA": [("2026-11-10", 1.0, 4.0)], "BBB": [("2026-11-20", 35.0, 1.0)], "BRK.B": [("2026-12-01", 2.0, 3.0)]}, got
    assert B.factor(got["AAA"], "2026-11-09", "2026-12-02") == 4.0 and B.factor(got["AAA"], "2026-11-10", "2026-12-02") == 1.0, "a count of the split's own day is already split"
    assert abs(B.factor(got["BBB"], "2026-11-01", "2026-12-02") - 1 / 35) < 1e-12 and B.factor(None, "a", "b") == 1.0
    assert B.months("2026-11-30", "2027-01-02") == ["2026-11", "2026-12", "2027-01"]


def test_the_newest_filed_count_and_the_ledgers_reading():
    doc = filed((900, "2025-12-31", "2026-02-13", "10-K"), (950, "2026-09-30", "2026-11-03", "10-Q"), (900, "2025-12-31", "2026-11-03", "10-Q"), (0, "2026-10-31", "2026-11-20", "10-Q"))
    assert B.newest_count(doc) == [950.0, "2026-09-30", "2026-11-03", "10-Q"], "the newest filing's newest period; a count of nought is no count"
    assert B.newest_count({}) is None and B.newest_count({"concepts": {"shares_outstanding": [{"val": 5}]}}) is None
    assert B.fund_reading({"rows": [["2026-12-01", 680.1, 510.25, 347021.0], ["2026-11-30", 679.0, 500.0, 339500.0]]}) == [510.25, "2026-12-01"]
    assert B.fund_reading({"rows": []}) is None and B.fund_reading(None) is None and B.fund_reading({"rows": [["2026-12-01", 1.0, 0, 0]]}) is None


def test_a_count_massive_read_later_always_wins_and_the_score_is_kept():
    tally = {}
    kept = {"w": 1005.0, "c": 1005.0, "d": "2026-11-20", "s": "sec", "ok": True}
    cur, events = B.advance(kept, {"w": 1000.0, "c": 1000.0, "d": "2026-11-28", "s": "massive"}, "2026-12-01", "2026-12-02", None, False, tally=tally)
    assert cur == {"w": 1000.0, "c": 1000.0, "d": "2026-11-28", "s": "massive", "ok": True} and events == []
    assert tally == {"sec": {"n": 1, "within_1_percent": 1, "within_5_percent": 1}}
    cur, _ = B.advance(kept, {"w": 1000.0, "c": 1000.0, "d": "2026-11-20", "s": "massive"}, "2026-12-01", "2026-12-02", None, False, tally=tally)
    assert cur["s"] == "sec" and cur["w"] == 1005.0 and tally["sec"]["n"] == 1, "the same day is not later"
    assert B.advance(None, None, None, "2026-12-02", None, False) == (None, [])


def test_a_split_is_applied_once():
    split = [("2026-12-01", 1.0, 4.0)]
    base = {"w": 1000.0, "c": 600.0, "d": "2026-11-28", "s": "massive"}
    cur, events = B.advance(None, base, None, "2026-12-02", split, False)
    assert (cur["w"], cur["c"], events) == (4000, 2400, ["split"])
    again, events = B.advance(cur, base, "2026-12-02", "2026-12-03", split, False)
    assert (again["w"], again["c"], events) == (4000, 2400, []), "the run before brought it through that day"
    cur, events = B.advance(None, dict(base, d="2026-12-01"), None, "2026-12-02", split, False)
    assert cur["w"] == 1000.0 and events == [], "Massive read it on the split's day: its count is already split"


def test_a_newer_filed_count_moves_the_kept_one_when_it_is_the_same_count():
    base = {"w": 1000.0, "c": 1000.0, "d": "2026-11-01", "s": "massive"}
    cur, events = B.advance(None, base, None, "2026-12-02", None, False, sec=[1040.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert cur == {"w": 1040, "c": 1040, "d": "2026-11-05", "s": "sec", "ok": True} and events == ["moved"], "one share class: the two counts are one"
    cur, events = B.advance(None, dict(base, c=600.0), None, "2026-12-02", None, False, sec=[1040.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert (cur["w"], cur["c"]) == (1040, 600.0), "several classes: the one class keeps Massive's count"
    cur, events = B.advance(None, base, None, "2026-12-02", None, False, sec=[1040.0, "2026-09-30", "2026-10-30", "10-Q"])
    assert cur["s"] == "massive" and events == [], "a filing older than Massive's reading says nothing new"
    cur, events = B.advance(None, {"w": 35000.0, "c": 35000.0, "d": "2026-11-01", "s": "massive"}, None, "2026-12-02", [("2026-11-20", 35.0, 1.0)], False, sec=[35350.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert events == ["split", "moved"] and cur["w"] == cur["c"] == 1010, "the filing counted the shares before the later split, as Massive's reading of 2026-11-01 did"
    cur, events = B.advance(None, {"w": None, "c": 50.0, "d": "2026-11-01", "s": "massive"}, None, "2026-12-02", None, False, sec=[1040.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert events == [] and cur["c"] == 50.0, "no weighted count kept: none is made up"


def test_a_count_far_from_the_kept_one_is_held_until_the_source_has_earned_it():
    base = {"w": 1000.0, "c": 600.0, "d": "2026-11-01", "s": "massive"}
    cur, events = B.advance(None, base, None, "2026-12-02", None, False, sec=[600.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert events == ["held"] and cur["w"] == 1000.0 and cur["held"] == [600.0, "sec 2026-09-30"] and "ok" not in cur, "another basis (one class of several): Massive's count stays"
    nxt, events = B.advance(cur, base, "2026-12-02", "2027-02-20", None, False, sec=[610.0, "2026-12-31", "2027-02-15", "10-K"])
    assert events == ["held"] and nxt["w"] == 1000.0, "this ticker never agreed with its filings: a second filing does not make them right"
    earned = dict(base, ok=True, held=[1500.0, "sec 2026-09-30"])
    nxt, events = B.advance(earned, base, "2026-12-02", "2027-02-20", None, False, sec=[1510.0, "2026-12-31", "2027-02-15", "10-K"])
    assert events == ["confirmed"] and nxt["w"] == 1510 and nxt["s"] == "sec" and "held" not in nxt, "a big change the next filing repeats is real"
    same, events = B.advance(earned, base, "2026-12-02", "2026-12-03", None, False, sec=[1500.0, "2026-09-30", "2026-11-05", "10-Q"])
    assert events == ["held"] and same["w"] == 1000.0, "the same filing again confirms nothing"


def test_a_funds_count_follows_the_ledger():
    base = {"w": None, "c": 500.0, "d": "2026-11-28", "s": "massive"}
    cur, events = B.advance(None, base, None, "2026-12-02", None, True, sec=[9.0, "2026-09-30", "2026-12-01", "10-Q"], fund=[510.25, "2026-12-01"])
    assert events == ["moved"] and cur == {"w": None, "c": 510, "d": "2026-12-01", "s": "ledger", "ok": True}, "a fund is never moved by a filing"
    cur2, events = B.advance(cur, base, "2026-12-02", "2026-12-03", None, True, fund=[510.25, "2026-12-01"])
    assert events == [] and cur2 == cur
    far, events = B.advance(None, base, None, "2026-12-02", None, True, fund=[5000.0, "2026-12-01"])
    assert events == ["held"] and far["c"] == 500.0, "the whole fund's assets over one class's NAV is another basis"
    none, events = B.advance(None, {"w": None, "c": None, "d": "2026-11-28", "s": "massive"}, None, "2026-12-02", None, True, fund=[510.0, "2026-12-01"])
    assert events == [] and none["c"] is None, "Massive gave this fund no count: none is given for it"


def test_a_details_document_is_massives_with_the_counts_of_today():
    res = massive_details("AAPL", "CS", 1000, 1000, 250000.0)["results"]
    doc = B.details(res, {"w": 1040, "c": 1040, "d": "2026-11-05", "s": "sec", "ok": True})
    assert doc["results"]["weighted_shares_outstanding"] == 1040 and doc["results"]["share_class_shares_outstanding"] == 1040 and doc["results"]["market_cap"] == 260000.0
    assert doc["kept"] == {"base": "massive", "shares": {"source": "sec", "as_of": "2026-11-05"}} and doc["results"]["ticker"] == "AAPL" and doc["results"]["list_date"] == "1990-01-02"
    assert res["weighted_shares_outstanding"] == 1000 and "cik" in res, "Massive's own document is not touched"
    plainly = B.details(massive_details("HPEpC", "PFD")["results"], {"w": None, "c": None, "d": "2026-11-28", "s": "massive"})
    assert plainly["kept"] == {"base": "massive"} and "weighted_shares_outstanding" not in plainly["results"]
    new = B.details_new(B.list_row("NEWCO", {"name": "NewCo", "etf": False, "exchange": "Q"}, "t"))
    assert new["results"] == {"ticker": "NEWCO", "name": "NewCo", "market": "stocks", "locale": "us", "primary_exchange": "XNAS", "type": "CS", "active": True, "currency_name": "usd"}
    assert B.due(None, "a", "2026-12-02", "AAPL") and B.due(["a", "2026-12-01"], "b", "2026-12-02", "AAPL") and not B.due(["a", "2026-12-01"], "a", "2026-12-02", "AAPL")
    assert B.due(["a", "2026-11-01"], "a", "2026-12-02", "AAPL") and not B.due(["a", "2026-11-13"], "a", "2026-12-02", "AAPL"), "written again by 30 days at the latest, 21 at the earliest"


# ----------------------------------------------------------------------------------------------- whole runs
def test_the_first_run_keeps_massives_list_and_every_document_without_identifiers():
    world()
    out = run()
    assert out["not_written"] == [] and out["list"]["from"] == "massive" and out["list"]["rows"] == 5 and out["list"]["written"] and not out["list"]["frozen"]
    assert out["details"]["massive_documents_read"] == 5 and out["details"]["written"] == 5 and out["details"]["counts"] == {"count_from_massive": 4, "held_now": 0}
    assert sorted(FAKE.puts) == sorted([L.SHELF + "ticker-details/%s.json.gz" % t for t in ("AAPL", "BRK.B", "SPY", "HPEpC", "OLDCO")] + [L.STATE, L.SHELF + L.LIST, L.MANIFEST])
    for key in FAKE.puts:
        text = json.dumps(FAKE.read(key))
        assert '"cik"' not in text and "figi" not in text and "BBG0" not in text and "0000000001" not in text, key
    state = FAKE.read(L.STATE)
    assert state["through"] == "2026-12-02" and state["shares"]["BRK.B"] == {"w": 2000.0, "c": 1300.0, "d": "2026-11-28", "s": "massive"} and "HPEpC" not in state["shares"]
    again = run()
    assert again["details"]["changed"] == 0 and sorted(FAKE.puts) == sorted([L.STATE, L.SHELF + L.LIST, L.MANIFEST]), "an unchanged document is not written again; the list is, every day"
    month = run(at=NOW + timedelta(days=31))
    assert month["list"]["frozen"] and month["details"]["changed"] >= 4, "a document on the shelf is written again before the stand-in would refuse it for its age"


def test_newer_counts_reach_the_shelf_and_the_stand_in_answers_from_it():
    world()
    FAKE.keep(L.SEC + "AAPL.json", filed((1030, "2026-09-26", "2026-11-30", "10-K")), NOW - timedelta(days=1))
    FAKE.keep(L.SEC + "BRK-B.json", filed((1300, "2026-09-30", "2026-11-30", "10-Q")), NOW - timedelta(days=1))
    FAKE.keep(L.LEDGER, {"funds": {"SPY": {"rows": [["2026-12-01", 680.0, 512.4, 348432.0]]}}})
    FAKE.keep(L.BANK + "splits/2026-12.json.gz", {"results": [{"ticker": "OLDCO", "execution_date": "2026-12-01", "split_from": 10, "split_to": 1}]})
    out = run()
    assert out["details"]["counts"] == {"count_from_ledger": 1, "count_from_massive": 2, "count_from_sec": 1, "held": 1, "held_now": 1, "moved": 2, "split": 1}, out["details"]["counts"]
    assert out["details"]["filings"] == {"files_changed_since_last_looked": 2, "read": 2, "left_for_the_next_run": 0, "stocks_with_a_filed_count": 2}
    aapl = FAKE.read(L.SHELF + "ticker-details/AAPL.json.gz")
    assert aapl["results"]["weighted_shares_outstanding"] == 1030 and aapl["results"]["market_cap"] == 257500.0 and aapl["kept"]["shares"] == {"source": "sec", "as_of": "2026-11-30"}
    assert FAKE.read(L.SHELF + "ticker-details/BRK.B.json.gz")["results"]["weighted_shares_outstanding"] == 2000, "one class's count does not replace the count of all"
    assert FAKE.read(L.SHELF + "ticker-details/SPY.json.gz")["results"]["share_class_shares_outstanding"] == 512
    assert FAKE.read(L.SHELF + "ticker-details/OLDCO.json.gz")["results"]["weighted_shares_outstanding"] == 30
    FAKE.gets.clear()
    nxt = run(at=NOW + timedelta(days=1))
    assert nxt["details"]["filings"]["files_changed_since_last_looked"] == 0 and not [k for k in FAKE.gets if k.startswith(L.SEC)], "a filing already looked at is not read again"
    assert FAKE.read(L.SHELF + "ticker-details/AAPL.json.gz")["results"]["weighted_shares_outstanding"] == 1030 and nxt["details"]["counts"].get("split") is None
    MS._S3 = FAKE
    MS._object_cache.clear()
    d = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/tickers/AAPL?apiKey=K", NOW + timedelta(days=2)))
    assert d["stand_in"]["source"] == "shelf ticker-details" and d["results"]["weighted_shares_outstanding"] == 1030 and "cik" not in d["results"]
    d = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&limit=1000&apiKey=K", NOW + timedelta(days=2)))
    assert d["stand_in"]["source"] == "shelf tickers-stocks-active/latest" and [r["ticker"] for r in d["results"]] == ["AAPL", "BRK.B", "HPEpC", "OLDCO", "SPY"]


def test_once_massive_stops_the_directory_keeps_the_list():
    world(list_written=NOW - timedelta(days=5))
    out = run()
    lst = out["list"]
    assert lst["frozen"] and lst["from"] == "directory" and lst["rows"] == 5 and lst["new_e_g"] == ["NEWCO"] and lst["gone_e_g"] == ["OLDCO"] and lst["written"]
    kept = FAKE.read(L.SHELF + L.LIST)
    assert [r["ticker"] for r in kept["results"]] == ["AAPL", "BRK.B", "HPEpC", "NEWCO", "SPY"] and kept["sources"][1].startswith("nasdaqtrader")
    new = FAKE.read(L.SHELF + "ticker-details/NEWCO.json.gz")
    assert new["results"]["type"] == "CS" and new["kept"] == {"base": "nasdaqtrader symbol directory"} and out["details"]["counts"]["tickers_massive_never_described"] == 1
    assert L.SHELF + "ticker-details/OLDCO.json.gz" not in FAKE.store and L.BANK + "ticker-details/OLDCO.json.gz" in FAKE.store, "nothing is deleted; a delisted ticker is just not listed"
    MS._S3 = FAKE
    MS._object_cache.clear()
    late = NOW + timedelta(days=60)                                                     # Massive's own copies are long past 45 days
    assert MS.stand_in("https://api.polygon.io/v3/reference/tickers/NEWCO?apiKey=K", late) is None, "nor is the shelf's, unless the engine has kept running"
    FAKE.written[L.DIRECTORY] = NOW + timedelta(days=58, hours=22)                      # justhodl-us-eod has kept the directory fresh
    again = run(at=NOW + timedelta(days=59))
    assert again["list"]["rows_the_directory_gave_earlier"] == 1 and again["list"]["new_from_the_directory"] == 0 and again["not_written"] == []
    MS._object_cache.clear()
    d = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/tickers?market=stocks&type=CS&active=true&limit=1000&apiKey=K", late))
    assert [r["ticker"] for r in d["results"]] == ["AAPL", "BRK.B", "NEWCO"] and d["stand_in"]["source"] == "shelf tickers-stocks-active/latest"
    d = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/tickers/AAPL?apiKey=K", late))
    assert d["results"]["weighted_shares_outstanding"] == 1000 and d["stand_in"]["as_of"] == "2027-01-30"


def test_a_bad_read_replaces_nothing():
    world(list_written=NOW - timedelta(days=5))
    run()
    before = dict(FAKE.store)
    FAKE.keep(L.DIRECTORY, HEAD + "\nY|AAPL|Apple Inc. - Common Stock|Q|Q|N|100|N|N||AAPL|N", NOW + timedelta(hours=20), raw=True)
    out = run(at=NOW + timedelta(days=1))
    assert out["not_written"] == ["list"] and "under" in out["list"]["refused"][0] and FAKE.store[L.SHELF + L.LIST] == before[L.SHELF + L.LIST]
    assert out["details"]["tickers"] == 5, "the documents are still kept for the list as it stands"
    FAKE.keep(L.DIRECTORY, DIRECTORY, NOW - timedelta(days=9), raw=True)
    out = run(at=NOW + timedelta(days=2))
    assert "last written" in out["list"]["refused"][0] and out["not_written"] == ["list"]
    world()
    for t in ("AAPL", "BRK.B", "SPY"):
        del FAKE.store[L.BANK + "ticker-details/%s.json.gz" % t]
    out = run()
    assert out["not_written"] == ["details"] and "2 of the 5" in out["details"]["refused"][0] and L.STATE not in FAKE.store and out["list"]["written"]


def test_a_dry_run_writes_nothing_and_can_rehearse_the_day_massive_stops():
    world()
    before = dict(FAKE.store)
    out = run({"dry_run": True, "as_if_frozen": True, "show": ["AAPL", "NEWCO"]})
    assert FAKE.puts == [] and FAKE.store == before and out["dry_run"] and out["list"]["from"] == "directory" and out["list"]["new_e_g"] == ["NEWCO"]
    assert out["details"]["shown"]["AAPL"]["document"]["results"]["ticker"] == "AAPL" and out["details"]["shown"]["NEWCO"]["document"]["kept"]["base"].startswith("nasdaqtrader")
    assert run({"as_if_frozen": True})["list"]["from"] == "massive", "only a dry run can pretend"


def _ch(on, old, new, name="N"):
    return {"date": on, "oldSymbol": old, "newSymbol": new, "companyName": name}


def test_a_changed_ticker_is_followed_and_a_reused_or_gone_one_is_not():
    rows = B.merge_changes([_ch("2026-05-21", "BK", "BNY", "Bank of New York Mellon"), _ch("2014-12-31", "BTOP", "FUBO")],
                           [_ch("2026-05-21", "BK", "BNY", "Bank of New York Mellon"), _ch("2024-01-02", "AAA", "BBB"), _ch("2025-01-02", "BBB", "CCC"),
                            _ch("2026-05-01", "ETHM", "DYNC"), _ch("2025-03-01", "GOLDX", "B"), _ch("2025-04-01", "BF-B", "BFB"), {"date": None}, "x"])
    assert len(rows) == 7 and rows[0]["oldSymbol"] == "BTOP" and any(x["oldSymbol"] == "BF.B" for x in rows)
    got = B.now_called(rows, {"BNY", "CCC", "FUBO", "GOLDX", "B", "BFB"})
    assert got["BK"] == {"to": "BNY", "on": "2026-05-21", "name": "Bank of New York Mellon"}
    assert got["AAA"]["to"] == "CCC" and got["BBB"]["to"] == "CCC" and got["BF.B"]["to"] == "BFB", "a second change is followed"
    assert "ETHM" not in got, "the new listing has gone too"
    assert "GOLDX" not in got, "somebody trades under the old letters today"
    assert "BTOP" not in got, "an old change is not used"


def test_changes_are_kept_and_a_short_read_leaves_the_last_answer():
    world()
    FAKE.keep(L.CHANGES_KEPT, [_ch("2023-01-%02d" % (1 + i % 28), "OLD%d" % i, "NEW%d" % i) for i in range(1200)])
    FAKE.keep(L.CHANGES_NEW, [_ch("2026-12-01", "OLDAAPL", "AAPL", "Apple")])
    was, L.B.MIN_LISTED = B.MIN_LISTED, 3
    try:
        out = run()["ticker_changes"]
        assert out == {"kept_before": 1200, "read": 1, "changes": 1201, "renamed": 1}
        doc = FAKE.read(L.CHANGES)
        assert doc["renamed"] == {"OLDAAPL": {"to": "AAPL", "on": "2026-12-01", "name": "Apple"}} and len(FAKE.read(L.CHANGES_KEPT)) == 1201
        FAKE.keep(L.CHANGES_KEPT, [])
        assert "refused" in run()["ticker_changes"] and FAKE.read(L.CHANGES) == doc
    finally:
        B.MIN_LISTED = was


def test_it_reads_the_bucket_only_starts_nothing_and_deletes_nothing():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(HERE, "..", "source", "rs_build.py"), encoding="utf-8").read()
    for word in ("urllib", "requests", "managed_secret", "apikey", "lambda_client", ".invoke(", "put_events", "sqs", "sns", "delete_object"):
        assert word not in src, word
    for word in ("urllib", "boto3", "socket"):
        assert word not in pure, "the builder is pure: " + word
    assert "://" not in src and "://" not in pure and src.count("print(") == 1 and "\x40" not in src and "\x40" not in pure


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
