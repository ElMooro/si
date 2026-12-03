"""justhodl-actions-index offline tests: the banks' months -> one document a ticker, what is added once the bank is
frozen, what is refused, whole runs, and the stand-in reading what was built.  No network, no AWS.  Rows are made up,
in the exact shapes of the banks' own.

Run: python3 aws/lambdas/justhodl-actions-index/tests/run_tests.py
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
NOW = datetime(2026, 12, 2, 3, 40, tzinfo=timezone.utc)


class FakeS3:
    def __init__(self):
        self.store, self.written, self.puts, self.gets = {}, {}, [], []

    def keep(self, key, doc, when=None):
        self.store[key] = gzip.compress(json.dumps(doc).encode())
        self.written[key] = when or NOW - timedelta(hours=5)

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key]), "LastModified": self.written.get(Key, NOW)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body
        self.written[Key] = NOW
        self.puts.append(Key)

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        keys = sorted(k for k in self.store if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        page = keys[start:start + MaxKeys]
        out = {"Contents": [{"Key": k, "LastModified": self.written[k], "Size": len(self.store[k])} for k in page]}
        if start + MaxKeys < len(keys):
            out["NextContinuationToken"] = str(start + MaxKeys)
        return out

    def read(self, key):
        return json.loads(gzip.decompress(self.store[key]))


FAKE = FakeS3()
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
sys.modules.setdefault("botocore", types.ModuleType("botocore"))
sys.modules.setdefault("botocore.config", types.SimpleNamespace(Config=lambda **k: None))

import ai_build as B                    # noqa: E402
import lambda_function as L             # noqa: E402
import massive_standin as MS            # noqa: E402

L.s3 = FAKE
BANK, FMPB, SHELF = L.BANK, L.FMP_BANK, L.SHELF


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW


L.datetime = Clock


def months(first, n):
    y, m = int(first[:4]), int(first[5:])
    out = []
    for _ in range(n):
        out.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def div(ticker, day, amount=0.5, kind="CD"):
    return {"cash_amount": amount, "currency": "USD", "declaration_date": day[:8] + "01", "dividend_type": kind, "ex_dividend_date": day, "frequency": 4,
            "id": "E%s%s" % (ticker, day.replace("-", "")), "pay_date": day[:8] + "28", "record_date": day, "ticker": ticker}


def split(ticker, day, a=1, b=2):
    return {"execution_date": day, "id": "S%s%s" % (ticker, day), "split_from": a, "split_to": b, "ticker": ticker}


def world(listed=5200, fresh=True):
    """A bucket with the Polygon bank's months, a list of listings and FMP's calendar months."""
    FAKE.__init__()
    names = ["T%04d" % i for i in range(listed - 4)] + ["KO", "AAPL", "BRK.B", "NONE"]
    FAKE.keep(BANK + "tickers-stocks-active/latest.json.gz", [{"ticker": t, "active": True, "type": "CS", "market": "stocks"} for t in names])
    dm, sm = months("2002-01", 300), months("2001-01", 312)
    old = NOW - timedelta(days=37)
    for i, month in enumerate(dm):
        rows = [div("T0001", month + "-10"), div("OTCXF", month + "-11")]
        if month[5:] in ("03", "06", "09", "12"):
            rows.append(div("KO", month + "-14", 0.4 + i / 1000.0))
        if month == "2026-11":
            rows.append(div("AAPL", "2026-11-12", 0.26))
            rows.append(div("BRK.B", "2026-11-20", 1.0, "SC"))
        last = month == dm[-1]
        FAKE.keep(BANK + "dividends/%s.json.gz" % month, rows, when=(NOW - timedelta(hours=5) if fresh else NOW - timedelta(days=9)) if last else old)
    for month in sm:
        rows = [split("AAPL", "2020-08-31", 1, 4)] if month == "2020-08" else [split("OTCXF", month + "-05")] if month.endswith("-01") else []
        FAKE.keep(BANK + "splits/%s.json.gz" % month, rows, when=(NOW - timedelta(hours=6) if fresh else NOW - timedelta(days=9)) if month == sm[-1] else old)
    FAKE.keep(FMPB + "dividends-calendar/2026-11.json.gz", [
        {"symbol": "KO", "date": "2026-11-27", "recordDate": "2026-11-27", "paymentDate": "2026-12-15", "declarationDate": "", "adjDividend": 0.6, "dividend": 0.6, "yield": 3.0, "frequency": "Quarterly"},
        {"symbol": "T0002", "date": "2026-11-20", "dividend": 0.2, "frequency": "Monthly"}])
    FAKE.keep(FMPB + "dividends-calendar/2026-12.json.gz", [
        {"symbol": "BRK-B", "date": "2026-12-01", "recordDate": "2026-12-01", "paymentDate": "", "declarationDate": "2026-11-25", "adjDividend": 2.0, "dividend": 2.0, "frequency": "Special"},
        {"symbol": "KO", "date": "2026-12-15", "dividend": 0.61, "frequency": "Quarterly"},        # the bank holds KO 2026-12-14: the same event
        {"symbol": "BDIV.TO", "date": "2026-12-31", "dividend": 0.14, "frequency": "Monthly"},     # not on the list
        {"symbol": "T0003", "date": "2026-12-05", "dividend": 0, "frequency": "Monthly"}])
    FAKE.keep(FMPB + "splits-calendar/2026-12.json.gz", [{"symbol": "T0004", "date": "2026-12-10", "numerator": 1, "denominator": 15, "splitType": "stock-split"},
                                                        {"symbol": "T0005", "date": "2026-12-11", "numerator": 3, "denominator": 2, "splitType": "stock-split"}])
    return names


def test_rows_of_and_spelling():
    assert B.rows_of([{"a": 1}, 3]) == [{"a": 1}] and B.rows_of({"results": [{"b": 2}]}) == [{"b": 2}] and B.rows_of(None) == [] and B.rows_of({"x": 1}) == []
    assert B.spell("brk-b") == "BRK.B" and B.spell(" ko ") == "KO" and B.spell(None) == ""


def test_collect_keeps_rows_as_they_are_for_the_wanted_tickers_only():
    rows = [div("KO", "2026-03-14"), div("XX", "2026-03-15"), {"ticker": "KO"}, div("KO", "2026-06-14")]
    got = B.collect("dividends", rows, {"KO", "AAPL"})
    assert list(got) == ["KO"] and got["KO"] == [rows[0], rows[3]] and got["KO"][0] is rows[0], "a row is kept as it is, and one without a date is not a row"
    B.collect("dividends", [div("AAPL", "2026-11-12")], {"KO", "AAPL"}, got)
    assert sorted(got) == ["AAPL", "KO"]


def test_a_document_is_newest_first_whole_and_the_same_bytes_for_the_same_rows():
    a, b, c = div("KO", "2025-03-14"), div("KO", "2026-03-13"), div("KO", "2025-09-15")
    doc = B.document("dividends", "KO", [a, b, c])
    assert doc["ticker"] == "KO" and doc["complete"] is True and [r["ex_dividend_date"] for r in doc["results"]] == ["2026-03-13", "2025-09-15", "2025-03-14"]
    assert doc["sources"] == ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]
    assert B.encode(B.document("dividends", "KO", [c, a, b])) == B.encode(doc) and B.digest(B.document("dividends", "KO", [c, b, a])) == B.digest(doc)
    assert B.digest(B.document("dividends", "KO", [a, b])) != B.digest(doc)
    none = B.document("splits", "NONE", [])
    assert none == {"ticker": "NONE", "complete": True, "results": [], "sources": ["polygon-bank splits (Massive's own rows, months since 1993-06)"]}, "'none' is an answer"


def test_the_bank_is_frozen_only_after_three_days_without_a_write():
    today = date(2026, 12, 2)
    assert B.frozen(date(2026, 12, 1), today) is False and B.frozen(date(2026, 11, 29), today) is False
    assert B.frozen(date(2026, 11, 28), today) is True and B.frozen(None, today) is True


def test_an_fmp_row_takes_massives_field_names_and_nothing_fmp_does_not_say():
    got = B.shape("dividends", {"symbol": "BRK-B", "date": "2026-12-01", "recordDate": "2026-12-01", "paymentDate": "", "declarationDate": "2026-11-25", "adjDividend": 1.0, "dividend": 2.0, "frequency": "Special"})
    assert got == {"ticker": "BRK.B", "ex_dividend_date": "2026-12-01", "cash_amount": 2.0, "record_date": "2026-12-01", "declaration_date": "2026-11-25",
                   "stand_in_source": "fmp dividends-calendar"}, "no type, no currency, no pay date, no made-up frequency; the amount as paid, not the adjusted one"
    assert B.shape("dividends", {"symbol": "KO", "date": "2026-12-15", "dividend": 0.61, "frequency": "Quarterly"})["frequency"] == 4
    assert B.shape("dividends", {"symbol": "O", "date": "2026-12-15", "dividend": 0.26, "frequency": "Monthly"})["frequency"] == 12
    for bad in ({"symbol": "KO", "date": "2026-12-15", "dividend": 0}, {"symbol": "KO", "date": "", "dividend": 1}, {"symbol": "", "date": "2026-12-15", "dividend": 1},
                {"symbol": "KO", "date": "2026-12-15", "dividend": "n/a"}, {"symbol": "KO", "date": "2026-12-15", "dividend": float("nan")}):
        assert B.shape("dividends", bad) is None, bad
    assert B.shape("splits", {"symbol": "T0004", "date": "2026-12-10", "numerator": 1, "denominator": 15, "splitType": "stock-split"}) == {
        "ticker": "T0004", "execution_date": "2026-12-10", "split_from": 15, "split_to": 1, "stand_in_source": "fmp splits-calendar"}, "one new share for fifteen old"
    assert B.shape("splits", {"symbol": "T0005", "date": "2026-12-11", "numerator": 3, "denominator": 2})["split_to"] == 3
    assert B.shape("splits", {"symbol": "T", "date": "2026-12-11", "numerator": 0, "denominator": 2}) is None


def test_fmp_adds_only_rows_after_the_banks_last_day_that_the_bank_does_not_hold():
    held = {"KO": [div("KO", "2026-12-14", 0.61)], "AAPL": [div("AAPL", "2026-11-12")]}
    fmp = [{"symbol": "KO", "date": "2026-12-15", "dividend": 0.61},           # one day from a row the bank holds: the same event
           {"symbol": "KO", "date": "2027-03-13", "dividend": 0.62},           # new
           {"symbol": "AAPL", "date": "2026-11-20", "dividend": 0.3},          # dated before the freeze: Massive was still answering then
           {"symbol": "AAPL", "date": "2026-11-23", "dividend": 0.3},          # the freeze day itself is not after it
           {"symbol": "ZZZZ", "date": "2026-12-20", "dividend": 1.0},          # not wanted
           {"symbol": "BRK-B", "date": "2026-12-01", "dividend": 2.0}]
    n = B.top_up("dividends", held, fmp, {"KO", "AAPL", "BRK.B"}, date(2026, 11, 23))
    assert n == 2 and [r["ex_dividend_date"] for r in held["KO"]] == ["2026-12-14", "2027-03-13"] and len(held["AAPL"]) == 1
    assert held["BRK.B"][0]["stand_in_source"] == "fmp dividends-calendar" and "ZZZZ" not in held
    doc = B.document("dividends", "KO", held["KO"])
    assert doc["sources"][1] == "fmp dividends-calendar (rows dated after Massive stopped feeding the bank)"
    assert B.top_up("dividends", held, fmp, {"KO", "AAPL", "BRK.B"}, date(2026, 11, 23)) == 0, "a second pass adds nothing"


def test_a_bad_read_is_refused():
    assert B.check("dividends", 13271, 296, 600000, 598000) == [] and B.check("splits", 13271, 321, 5000, None) == []
    assert "list of listings" in B.check("dividends", 4000, 296, 600000, None)[0]
    assert "month files" in B.check("dividends", 13271, 150, 600000, None)[0]
    assert "fell from" in B.check("dividends", 13271, 296, 500000, 600000)[0]
    assert B.check("dividends", 13271, 296, 590000, 600000) == [], "a small fall is a correction, not a bad read"


def test_a_whole_run_writes_every_listed_ticker_and_the_next_run_writes_nothing():
    names = world()
    out = L.lambda_handler({}, None)
    d, s = out["sets"]["dividends"], out["sets"]["splits"]
    assert out["listed"] == 5200 and out["not_written"] == [] and d["months_read"] == 300 and s["months_read"] == 312
    assert d["tickers"] == 5200 and d["with_rows"] == 4 and d["written"] == 5200 and s["written"] == 5200 and s["with_rows"] == 1 and d["frozen"] is False and d["rows_from_fmp"] == 0
    ko = FAKE.read(SHELF + "dividends/KO.json.gz")
    assert ko["complete"] is True and len(ko["results"]) == 100 and ko["results"][0]["ex_dividend_date"] == "2026-12-14" and ko["results"][-1]["ex_dividend_date"] == "2002-03-14"
    assert ko["results"][0]["id"] == "EKO20261214" and ko["results"][0]["dividend_type"] == "CD", "Massive's own row, field for field"
    assert FAKE.read(SHELF + "dividends/NONE.json.gz")["results"] == [] and FAKE.read(SHELF + "splits/AAPL.json.gz")["results"][0]["split_to"] == 4
    assert FAKE.read(SHELF + "dividends/BRK.B.json.gz")["results"][0]["dividend_type"] == "SC"
    assert SHELF + "dividends/OTCXF.json.gz" not in FAKE.store, "a ticker that is not on the list has no document"
    assert not any(k.startswith(FMPB) for k in FAKE.gets), "while Massive feeds the bank, FMP's months are not even read"
    man = json.loads(FAKE.store[L.MANIFEST])
    assert man["sets"]["dividends"]["rows_kept"] == d["rows"] and man["listed"] == 5200 and "shown" not in man["sets"]["dividends"]
    assert len(FAKE.puts) == 5200 * 2 + 3 and set(names) == {k.rsplit("/", 1)[1][:-8] for k in FAKE.puts if "/dividends/" in k}
    recent = FAKE.read(L.RECENT)
    assert recent["schema"] == "splits-recent.v1" and recent["results"] == [] and s["recent_list"]["rows"] == 0, "the only split kept is years old: an empty list is still the list"
    FAKE.puts.clear()
    again = L.lambda_handler({}, None)
    assert again["sets"]["dividends"]["changed"] == 0 and again["sets"]["splits"]["changed"] == 0 and FAKE.puts == [L.MANIFEST], "only the manifest is written when nothing changed"
    FAKE.keep(BANK + "dividends/2026-12.json.gz", [div("T0001", "2026-12-10"), div("KO", "2026-12-14", 0.57), div("AAPL", "2026-12-30", 0.27)])
    FAKE.puts.clear()
    third = L.lambda_handler({}, None)
    assert third["sets"]["dividends"]["changed"] == 2 and sorted(k for k in FAKE.puts if "/dividends/" in k) == [SHELF + "dividends/AAPL.json.gz", SHELF + "dividends/KO.json.gz"]
    assert FAKE.read(SHELF + "dividends/KO.json.gz")["results"][0]["cash_amount"] == 0.57 and L.STATE in FAKE.puts


def test_the_recent_splits_list_is_the_whole_markets_by_date():
    from datetime import date
    docs = {"NVDA": {"results": [{"ticker": "NVDA", "execution_date": "2026-06-10", "split_from": 1, "split_to": 10, "id": "x"}, {"execution_date": "2021-07-20", "split_from": 1, "split_to": 4}]},
            "AAA": {"results": [{"execution_date": "2026-06-10", "split_from": 20, "split_to": 1, "stand_in_source": "fmp splits-calendar"}, {"execution_date": "2026-09-01", "split_from": 0, "split_to": 2},
                                {"execution_date": "bad", "split_from": 1, "split_to": 2}]},
            "NONE": {"results": []}, "GONE": None}
    got = B.recent_splits(docs, date(2026, 12, 3))
    assert got["since"] == "2025-07-21" and got["count"] == 2 and [r["ticker"] for r in got["results"]] == ["AAA", "NVDA"], "oldest first, then by ticker"
    assert got["results"][1] == {"ticker": "NVDA", "execution_date": "2026-06-10", "split_from": 1.0, "split_to": 10.0}, "Massive's field names; no id carried"
    assert got["results"][0]["stand_in_source"] == "fmp splits-calendar" and got["results"][0]["split_from"] == 20.0, "a row FMP added after the bank froze says so"
    assert B.encode(got) == B.encode(B.recent_splits(dict(reversed(list(docs.items()))), date(2026, 12, 3))), "the same rows give the same bytes"
    assert B.digest(got["results"]) == B.digest(B.recent_splits(docs, date(2026, 12, 4))["results"]), "a day later the same rows are the same list"


def test_the_recent_list_is_written_when_its_rows_change_and_not_otherwise():
    world()
    FAKE.keep(BANK + "splits/2026-11.json.gz", [{"ticker": "T0001", "execution_date": "2026-11-12", "split_from": 1, "split_to": 3, "id": "s1"}])
    first = L.lambda_handler({}, None)
    assert first["sets"]["splits"]["recent_list"]["rows"] == 1 and first["sets"]["splits"]["recent_list"]["written"] is True
    assert FAKE.read(L.RECENT)["results"] == [{"ticker": "T0001", "execution_date": "2026-11-12", "split_from": 1.0, "split_to": 3.0}]
    FAKE.puts.clear()
    again = L.lambda_handler({}, None)
    assert "written" not in again["sets"]["splits"]["recent_list"] and L.RECENT not in FAKE.puts and L.STATE not in FAKE.puts
    FAKE.puts.clear()
    dry = L.lambda_handler({"dry_run": True}, None)
    assert dry["sets"]["splits"]["recent_list"]["rows"] == 1 and FAKE.puts == []


def test_a_dry_run_writes_nothing_and_can_show_a_document():
    world()
    out = L.lambda_handler({"dry_run": True, "show": ["KO", "NONE"]}, None)
    assert FAKE.puts == [] and out["dry_run"] is True and out["sets"]["dividends"]["changed"] == 5200 and out["sets"]["dividends"]["written"] == 0
    assert out["sets"]["dividends"]["shown"]["KO"]["results"][0]["ex_dividend_date"] == "2026-12-14" and out["sets"]["splits"]["shown"]["NONE"]["results"] == []


def test_once_the_bank_is_frozen_fmp_adds_the_rows_dated_after_its_last_day():
    world(fresh=False)                                       # the bank's newest months were last written nine days ago
    out = L.lambda_handler({}, None)
    d, s = out["sets"]["dividends"], out["sets"]["splits"]
    assert d["frozen"] is True and s["frozen"] is True and d["rows_from_fmp"] == 2 and s["rows_from_fmp"] == 2, (d, s)
    ko = FAKE.read(SHELF + "dividends/KO.json.gz")
    assert [(r["ex_dividend_date"], r.get("stand_in_source")) for r in ko["results"][:2]] == [("2026-12-14", None), ("2026-11-27", "fmp dividends-calendar")]
    assert len(ko["sources"]) == 2 and ko["complete"] is True
    brk = FAKE.read(SHELF + "dividends/BRK.B.json.gz")["results"]
    assert [(r["ex_dividend_date"], r["cash_amount"]) for r in brk] == [("2026-12-01", 2.0), ("2026-11-20", 1.0)] and "dividend_type" not in brk[0]
    assert FAKE.read(SHELF + "dividends/T0002.json.gz")["results"] == [], "FMP's row of 2026-11-20 is dated before the bank's last day (2026-11-23): Massive was answering"
    assert FAKE.read(SHELF + "splits/T0004.json.gz")["results"][0] == {"ticker": "T0004", "execution_date": "2026-12-10", "split_from": 15, "split_to": 1, "stand_in_source": "fmp splits-calendar"}
    assert any(k.startswith(FMPB + "dividends-calendar/2026-1") for k in FAKE.gets)


def test_a_short_list_or_too_few_months_writes_nothing_and_keeps_the_last_good_count():
    world()
    first = L.lambda_handler({}, None)
    kept = first["sets"]["dividends"]["rows"]
    for month in months("2002-01", 60):
        del FAKE.store[BANK + "dividends/%s.json.gz" % month]
    FAKE.puts.clear()
    out = L.lambda_handler({}, None)
    assert out["not_written"] == ["dividends"] and "month files" in out["sets"]["dividends"]["refused"][0] and not any("/dividends/" in k for k in FAKE.puts)
    man = json.loads(FAKE.store[L.MANIFEST])
    assert man["sets"]["dividends"]["rows_kept"] == kept and man["sets"]["dividends"]["refused"], "the count to measure the next run against is the last GOOD one"
    assert len(FAKE.read(SHELF + "dividends/KO.json.gz")["results"]) == 100, "the documents on the shelf stay whole"
    world(listed=300)
    FAKE.puts.clear()
    out = L.lambda_handler({}, None)
    assert out["listed"] == 0 and out["not_written"] == ["dividends", "splits"], "a list of 300 names is not the list"
    assert not any("/dividends/" in k or "/splits/" in k for k in FAKE.puts)


def test_the_stand_in_answers_from_what_was_built():
    world()
    L.lambda_handler({}, None)
    MS._s3 = lambda: FAKE
    for cache in (MS._object_cache, MS._doc_cache, MS._series_cache):
        cache.clear()
    now = NOW + timedelta(hours=2)
    raw = MS.stand_in("https://api.polygon.io/v3/reference/dividends?ticker=KO&limit=1000&apiKey=K", now)
    got = json.loads(raw)
    assert got["status"] == "OK" and len(got["results"]) == 100 and got["results"][0]["ex_dividend_date"] == "2026-12-14" and "next_url" not in got
    assert got["stand_in"]["source"] == "shelf dividends" and got["stand_in"]["built_from"] == ["polygon-bank dividends (Massive's own rows, months since 2000-08)"]
    ttm = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/dividends?ticker=KO&ex_dividend_date.gte=2025-12-02&limit=20&order=desc&sort=ex_dividend_date", now))
    assert [r["ex_dividend_date"] for r in ttm["results"]] == ["2026-12-14", "2026-09-14", "2026-06-14", "2026-03-14", "2025-12-14"]
    none = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/dividends?ticker=NONE&limit=1000", now))
    assert none["status"] == "OK" and none["results"] == [], "a ticker that pays nothing is answered 'none', not refused"
    sp = json.loads(MS.stand_in("https://api.polygon.io/v3/reference/splits?ticker=AAPL&limit=1000", now))
    assert [(r["execution_date"], r["split_from"], r["split_to"]) for r in sp["results"]] == [("2020-08-31", 1, 4)]
    assert MS.stand_in("https://api.polygon.io/v3/reference/dividends?ticker=OTCXF&limit=10", now) is None, "not on the list: no document, the refusal stands"


def test_it_starts_nothing_and_asks_no_provider():
    src = open(os.path.join(HERE, "..", "source", "lambda_function.py"), encoding="utf-8").read()
    pure = open(os.path.join(HERE, "..", "source", "ai_build.py"), encoding="utf-8").read()
    for word in ("lambda_client", ".invoke(", "put_events", "sqs", "sns", "urllib", "requests", "http://", "https://", "delete_object", "managed_secret", "ssm"):
        assert word not in src, word
    for word in ("urllib", "boto3", "socket", "http", "datetime.now", "time.time"):
        assert word not in pure, "the builder is pure: " + word
    assert "\x40" not in src and "\x40" not in pure
    cfg = json.load(open(os.path.join(HERE, "..", "config.json"), encoding="utf-8"))
    assert len(cfg["description"]) <= 256 and cfg["eventbridge_scheduler"]["cron"] == "cron(40 3 * * ? *)" and cfg["memory"] == 2048 and cfg["timeout"] == 600


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
