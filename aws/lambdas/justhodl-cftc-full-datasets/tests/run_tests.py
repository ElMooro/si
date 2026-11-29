"""justhodl-cftc-full-datasets offline tests: the history bank (cftc_bank.py) against a made-up CFTC and a made-up
warehouse, and the handler's two parts together. No network, no AWS. Every row here is made up.

Run: python3 aws/lambdas/justhodl-cftc-full-datasets/tests/run_tests.py
"""
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import sys
import types
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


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
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: FAKE))
import cftc_bank as B            # noqa: E402
import lambda_function as L      # noqa: E402

L.s3 = FAKE
NOW = datetime(2026, 11, 28, 21, 40, tzinfo=timezone.utc)


class Cftc:
    """A made-up CFTC: {(report, year): number of weekly reports}; two markets a report."""

    def __init__(self, first=2024, last=2026):
        self.weeks = {(r, y): 4 for r in B.REPORTS for y in range(first, last + 1)}
        self.calls, self.down, self.lie, self.once = [], set(), {}, set()

    def body(self, report, year):
        cols = list(B.ALWAYS) + list(B.REPORTS[report]["needs"])
        buf = io.StringIO()
        w = csv.writer(buf, quoting=csv.QUOTE_ALL)
        w.writerow(cols)
        for k in range(self.weeks.get((report, year), 0)):
            day = date(year, 1, 6) + timedelta(weeks=k)
            for code in ("001602", "13874A"):
                w.writerow(["%s%s" % (day.strftime("%y%m%d"), code), day.isoformat() + "T00:00:00.000", code, "MARKET - EXCHANGE", 1000 + k] + [10 + k] * len(B.REPORTS[report]["needs"]))
        return buf.getvalue().encode()

    def __call__(self, url, cap=None, timeout=None):
        assert B.allowed(url), url
        parts = urllib.parse.urlsplit(url)
        report = next(r for r, spec in B.REPORTS.items() if spec["dataset"] in parts.path)
        where = urllib.parse.parse_qs(parts.query)["$where"][0]
        year = int(where.split("'")[1][:4])
        kind = parts.path.rsplit(".", 1)[1]
        self.calls.append((parts.hostname, report, year, kind))
        if (parts.hostname, report, year) in self.down or (report, year) in self.down:
            raise B.Refused("NO_ANSWER_URLError")
        if (report, year) in self.once and sum(1 for c in self.calls if c[1:3] == (report, year) and c[3] == "csv") <= 2:
            raise B.Refused("NO_ANSWER_TimeoutError")              # both hosts stall the first time it is asked
        if kind == "json":
            return json.dumps([{"n": str(self.lie.get((report, year), 2 * self.weeks.get((report, year), 0)))}]).encode()
        return self.body(report, year)


TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


@test
def only_the_cftcs_two_hosts_over_tls_and_only_the_reports_it_banks_are_ever_asked():
    for report in B.REPORTS:
        for host in B.HOSTS:
            assert B.allowed(B.year_url(host, report, 2024)) and B.allowed(B.year_url(host, report, 2024, "json"))
    for url in ("http://publicreporting.cftc.gov/resource/6dca-aqww.csv", "https://publicreporting.cftc.gov.example.invalid/resource/6dca-aqww.csv",
                "https://publicreporting.cftc.gov/resource/other.csv", "https://user:pw@publicreporting.cftc.gov/resource/6dca-aqww.csv".replace("user:pw@", "u:p" + chr(64)),
                "https://publicreporting.cftc.gov:8443/resource/6dca-aqww.csv", "https://publicreporting.cftc.gov/resource/6dca-aqww.xml"):
        assert not B.allowed(url)
        try:
            B.fetch(url)
        except B.Refused as exc:
            assert str(exc) == "URL_NOT_ALLOWED"
        else:
            raise AssertionError("asked")
    assert B.NoRedirect().redirect_request(None, None, 302, "", {}, "https://elsewhere.invalid") is None
    assert B.CTX.check_hostname and B.CTX.verify_mode.name == "CERT_REQUIRED"


@test
def a_years_file_is_kept_only_when_it_is_whole_and_inside_its_year():
    cftc = Cftc()
    raw = cftc.body("legacy", 2025)
    facts = B.check_year(raw, "legacy", 2025)
    assert facts["rows"] == 8 and facts["markets"] == 2 and facts["reports"] == 4 and facts["first"] == "2025-01-06" and facts["last"] == "2025-01-27"
    text = raw.decode()
    for bad, why in ((text.replace("2025-01-13", "2024-01-13"), "REPORT_DATE_OUTSIDE_YEAR"), (text.replace("2025-01-13T", "13 Jan 2025 "), "REPORT_DATE_NOT_A_DATE"),
                     (text.replace('"open_interest_all"', '"oi"'), "COLUMNS_NOT_AS_EXPECTED"), (text.replace("250113001602", "250106001602"), "ROW_ID_REPEATED"),
                     (text + '"x","y"\n', "ROW_WIDTH"), ("", "EMPTY_ANSWER")):
        try:
            B.check_year(bad.encode(), "legacy", 2025)
        except B.Refused as exc:
            assert str(exc) == why, (str(exc), why)
        else:
            raise AssertionError(why)
    try:
        B.check_year(b"\xff\xfe\x00", "legacy", 2025)
    except B.Refused as exc:
        assert str(exc) == "NOT_TEXT"
    assert B.check_year(text.split("\n")[0].encode() + b"\n", "legacy", 2025)["rows"] == 0


@test
def a_year_must_equal_the_cftcs_own_count_and_the_second_host_is_tried():
    cftc = Cftc()
    body, facts = B.pull_year("tff", 2025, cftc)
    assert facts["rows"] == facts["source_count"] == 8 and facts["host"] == B.HOSTS[0] and gzip.decompress(body) == cftc.body("tff", 2025)
    assert B.pull_year("tff", 2025, cftc)[0] == body                              # the same rows are the same bytes
    cftc.down.add((B.HOSTS[0], "tff", 2025))
    assert B.pull_year("tff", 2025, cftc)[1]["host"] == B.HOSTS[1]
    cftc.lie[("tff", 2025)] = 9
    try:
        B.pull_year("tff", 2025, cftc)
    except B.Refused as exc:
        assert str(exc) == "ROWS_DIFFER_FROM_THE_CFTC_COUNT"
    else:
        raise AssertionError("kept a year that is not whole")


@test
def the_plan_is_this_year_first_then_january_then_a_sweep_then_what_is_missing_newest_first():
    first = B.plan({"reports": {}}, date(2026, 11, 28))
    assert first[:3] == [("tff", 2026, "this year"), ("disagg", 2026, "this year"), ("legacy", 2026, "this year")]      # futures only first, as before
    assert [r for r, _, _ in first[3:6]] == ["tff_combined", "disagg_combined", "legacy_combined"] and len(B.REPORTS) == 6
    assert len(first) == (2026 - 2006 + 1) * 4 + (2026 - 1986 + 1) + (2026 - 1995 + 1) == 157 and first[6][1] == 2025 and first[-1] == ("legacy", 1986, "not yet held")
    assert all(y >= B.REPORTS[r]["first_year"] for r, y, _ in first) and len(set((r, y) for r, y, _ in first)) == len(first)
    held = {"reports": {r: {"years": {str(y): {"checked_at": "c"} for y in range(spec["first_year"], 2027)}} for r, spec in B.REPORTS.items()}}
    held["reports"]["legacy"] = {"years": {str(y): {"checked_at": "2026-11-%02d" % (1 + y % 20)} for y in range(1986, 2027)}}
    steady = B.plan(held, date(2026, 11, 28))
    assert len(steady) == 12 and [w for _, _, w in steady] == ["this year"] * 6 + ["checked longest ago"] * 6
    assert ("legacy", 2000, "checked longest ago") in steady                      # 2000 % 20 == 0: the oldest check
    january = B.plan(held, date(2027, 1, 5))
    assert [(r, y) for r, y, w in january if w == "last year, in January"] == [(r, 2026) for r in B.REPORTS]
    assert all(y < 2026 for _, y, w in january if w == "checked longest ago")
    assert B.plan({"reports": {}}, date(2026, 11, 28), ["tff"], [2024, 2026]) == [("tff", 2026, "this year"), ("tff", 2024, "not yet held")]
    assert B.plan(held, date(2026, 11, 28), ["legacy"], [1990]) == [("legacy", 1990, "asked for")]


@test
def a_first_run_banks_every_year_and_a_quiet_day_writes_the_manifest_and_nothing_else():
    FAKE.store.clear()
    FAKE.puts.clear()
    cftc = Cftc(1986, 2026)
    for r, spec in B.REPORTS.items():
        for y in range(1986, spec["first_year"]):
            cftc.weeks.pop((r, y))
    out = B.run(FAKE, "b", NOW, {}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["phase"] == "STEADY" and out["years_missing"] == 0 and out["pulled"] == 157 and out["failed"] == [] and out["newest_report"] == "2026-01-27"
    assert len([k for k in FAKE.store if k.endswith(".csv.gz")]) == 157 and FAKE.puts[-1] == B.MANIFEST_KEY and FAKE.puts[-2] == B.MARKETS_KEY
    manifest = json.loads(FAKE.store[B.MANIFEST_KEY])
    assert manifest["schema"] == "cftc-history.v1" and manifest["version"] == "2.1.0" and manifest["reports_agree_on_newest"] is True
    entry = manifest["reports"]["legacy"]["years"]["1986"]
    assert entry["key"] == "data/warm/cftc/history/legacy/1986.csv.gz" and entry["rows"] == entry["source_count"] == 8 and entry["pulled_at"] == entry["checked_at"]
    assert gzip.decompress(FAKE.store[entry["key"]]) == cftc.body("legacy", 1986)
    assert manifest["reports"]["legacy"]["first_report"] == "1986-01-06" and manifest["reports"]["tff"]["years_held"] == 21
    FAKE.puts.clear()
    later = datetime(2026, 11, 29, 21, 40, tzinfo=timezone.utc)
    out = B.run(FAKE, "b", later, {}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["pulled"] == 0 and out["unchanged"] == 12 and FAKE.puts == [B.MANIFEST_KEY]          # the index did not change either
    again = json.loads(FAKE.store[B.MANIFEST_KEY])["reports"]["legacy"]["years"]["2026"]
    assert again["checked_at"] == later.isoformat(timespec="seconds") and again["pulled_at"] == NOW.isoformat(timespec="seconds")


@test
def a_new_report_rewrites_this_years_file_only_and_a_year_that_fails_keeps_what_is_held():
    FAKE.store.clear()
    cftc = Cftc()
    B.run(FAKE, "b", NOW, {"years": [2024, 2025, 2026]}, None, get=cftc, log=lambda *_: None, budget=600)
    held = dict(FAKE.store)
    FAKE.puts.clear()
    for r in B.REPORTS:
        cftc.weeks[(r, 2026)] = 5
    cftc.down.add(("legacy", 2026))
    out = B.run(FAKE, "b", NOW, {"years": [2024, 2025, 2026]}, None, get=cftc, log=lambda *_: None, budget=600)
    assert sorted(k for k in FAKE.puts if k.endswith(".gz")) == sorted("data/warm/cftc/history/%s/2026.csv.gz" % r for r in B.REPORTS if r != "legacy")
    assert out["failed"] == [{"file": "legacy 2026", "why": "NO_ANSWER_URLError"}] and FAKE.store["data/warm/cftc/history/legacy/2026.csv.gz"] == held["data/warm/cftc/history/legacy/2026.csv.gz"]
    manifest = json.loads(FAKE.store[B.MANIFEST_KEY])
    assert manifest["reports"]["tff"]["newest_report"] == "2026-02-03" and manifest["reports"]["legacy"]["newest_report"] == "2026-01-27" and manifest["reports_agree_on_newest"] is False
    assert manifest["reports"]["legacy"]["years"]["2026"]["rows"] == 8


@test
def a_year_that_stalls_is_asked_once_more_in_the_same_run():
    FAKE.store.clear()
    cftc = Cftc()
    cftc.once.add(("disagg", 2025))
    out = B.run(FAKE, "b", NOW, {"years": [2024, 2025, 2026]}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["retried"] == 1 and out["failed"] == [] and out["pulled"] == 18 and "data/warm/cftc/history/disagg/2025.csv.gz" in FAKE.store
    cftc.down.add(("legacy", 2025))
    out = B.run(FAKE, "b", NOW, {"reports": ["legacy"], "years": [2025]}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["retried"] == 1 and out["failed"] == [{"file": "legacy 2025", "why": "NO_ANSWER_URLError"}]


@test
def a_run_out_of_time_stops_asking_and_says_what_it_did_not_reach_and_a_dry_run_writes_nothing():
    FAKE.store.clear()
    FAKE.puts.clear()
    cftc = Cftc(2006, 2026)
    out = B.run(FAKE, "b", NOW, {}, None, get=cftc, log=lambda *_: None, budget=-1)
    assert out["pulled"] == 0 and out["not_reached"] == 157 and out["phase"] == "BACKFILL" and cftc.calls == [] and FAKE.puts == [B.MANIFEST_KEY]
    FAKE.store.clear()
    FAKE.puts.clear()
    out = B.run(FAKE, "b", NOW, {"dry_run": True, "reports": ["tff"], "years": [2026]}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["dry_run"] is True and out["pulled"] == 1 and FAKE.puts == [] and FAKE.store == {}


@test
def a_year_with_no_report_yet_is_not_missing():
    FAKE.store.clear()
    cftc = Cftc(2026, 2026)
    early = datetime(2027, 1, 2, 21, 40, tzinfo=timezone.utc)
    out = B.run(FAKE, "b", early, {"years": [2026, 2027]}, None, get=cftc, log=lambda *_: None, budget=600)
    assert out["empty"] == 6 and out["pulled"] == 6 and "data/warm/cftc/history/legacy/2027.csv.gz" not in FAKE.store
    manifest = json.loads(FAKE.store[B.MANIFEST_KEY])
    assert 2027 not in manifest["reports"]["legacy"]["years_missing"] and "2027" not in manifest["reports"]["legacy"]["years"]


@test
def the_index_of_markets_knows_when_each_was_first_and_last_reported_and_is_rebuilt_from_the_bank_itself():
    FAKE.store.clear()
    FAKE.puts.clear()
    cftc = Cftc(2023, 2026)
    plain = cftc.body

    def body(report, year):                                   # one market stops reporting after 2023, as Eurodollars did
        raw = plain(report, year).decode()
        return raw.encode() if year == 2023 else "\n".join(line for line in raw.splitlines() if '"13874A"' not in line).encode() + b"\n"
    cftc.body = body
    for key in list(cftc.weeks):
        cftc.weeks[key] = 4
    real_count = cftc.__call__

    class Half(Cftc):
        def __call__(self, url, cap=None, timeout=None):
            answer = real_count(url, cap, timeout)
            if url.split("?")[0].endswith(".json") and "'2023-" not in urllib.parse.unquote(url):
                return json.dumps([{"n": str(int(json.loads(answer)[0]["n"]) // 2)}]).encode()
            return answer
    half = Half(2023, 2026)
    half.body, half.weeks, half.calls = body, cftc.weeks, cftc.calls
    out = B.run(FAKE, "b", NOW, {"years": [2023, 2024, 2025, 2026]}, None, get=half, log=lambda *_: None, budget=600)
    assert out["failed"] == [] and out["pulled"] == 24 and out["markets_index"]["years_indexed"] == 24 and out["markets_index"]["years_pending"] == 0
    index = json.loads(FAKE.store[B.MARKETS_KEY])
    assert index["schema"] == "cftc-markets.v1" and set(index["reports"]) == set(B.REPORTS)
    assert index["reports"]["tff"]["13874A"] == ["MARKET - EXCHANGE", "2023-01-06", "2023-01-27"]            # last seen in 2023
    assert index["reports"]["legacy_combined"]["001602"] == ["MARKET - EXCHANGE", "2023-01-06", "2026-01-27"]
    manifest = json.loads(FAKE.store[B.MANIFEST_KEY])
    assert "extent" not in json.dumps(manifest) and manifest["markets_index"]["markets"]["tff"] == 2
    # the index is lost: the next run rebuilds it from the files the bank holds, asking the CFTC nothing for the old years
    del FAKE.store[B.MARKETS_KEY]
    half.calls.clear()
    out = B.run(FAKE, "b", NOW, {"reports": ["tff"], "years": [2026]}, None, get=half, log=lambda *_: None, budget=600)
    assert {c[2] for c in half.calls} == {2026} and out["markets_index"]["years_pending"] == 0 and out["markets_index"]["indexed_this_run"] == 23
    assert json.loads(FAKE.store[B.MARKETS_KEY])["reports"] == index["reports"]
    # a dry run reads and writes nothing of it; a run with no time left leaves the rest for the next
    del FAKE.store[B.MARKETS_KEY]
    FAKE.puts.clear()
    out = B.run(FAKE, "b", NOW, {"dry_run": True, "reports": ["tff"], "years": [2026]}, None, get=half, log=lambda *_: None, budget=600)
    assert B.MARKETS_KEY not in FAKE.store and FAKE.puts == [] and out["markets_index"]["years_pending"] == 23


@test
def an_unreadable_manifest_starts_again_rather_than_stopping_the_bank():
    FAKE.store.clear()
    FAKE.store[B.MANIFEST_KEY] = b"not json"
    out = B.run(FAKE, "b", NOW, {"reports": ["tff"], "years": [2026]}, None, get=Cftc(), log=lambda *_: None, budget=600)
    assert out["pulled"] == 1 and json.loads(FAKE.store[B.MANIFEST_KEY])["reports"]["tff"]["years"]["2026"]["rows"] == 8


@test
def the_handler_runs_both_parts_and_the_history_stage_can_never_break_the_first():
    class Answer:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return json.dumps([{"report_date_as_yyyy_mm_dd": "2026-11-17T00:00:00.000"}]).encode()
    L.urllib.request.urlopen = lambda req, timeout=None: Answer()
    cftc = Cftc()
    B.fetch = cftc
    try:
        FAKE.store.clear()
        out = json.loads(L.lambda_handler({"years": [2026]}, None)["body"])
        assert out["ok"] and out["loaded"] == {"legacy_futures": 1, "disaggregated_futures": 1} and out["history"]["pulled"] == 6
        summary = json.loads(FAKE.store["data/warm/cftc/latest-summary.json"])
        assert summary["history"]["newest_report"] == "2026-01-27" and summary["datasets"]["legacy_futures"]["latest_report"] == "2026-11-17"
        assert "data/warm/cftc/history/manifest.json" in FAKE.store and "data/warm/cftc/legacy_futures.json.gz" in FAKE.store
        FAKE.store.clear()
        out = json.loads(L.lambda_handler({"history": False}, None)["body"])
        assert out["history"] is None and "data/warm/cftc/history/manifest.json" not in FAKE.store and "history" not in json.loads(FAKE.store["data/warm/cftc/latest-summary.json"])

        def broken(*a, **k):
            raise RuntimeError("no")
        real, B.run = B.run, broken
        try:
            out = json.loads(L.lambda_handler({}, None)["body"])
            assert out["ok"] and out["history"] == {"data_unavailable": True, "reason": "RuntimeError"} and "data/warm/cftc/legacy_futures.json.gz" in FAKE.store
        finally:
            B.run = real
    finally:
        del B.fetch
        import importlib
        importlib.reload(B)


if __name__ == "__main__":
    failed = 0
    for fn in TESTS:
        try:
            fn()
            print("ok   " + fn.__name__)
        except Exception as exc:                      # noqa: BLE001
            failed += 1
            import traceback
            traceback.print_exc()
            print("FAIL " + fn.__name__ + ": " + type(exc).__name__ + " " + str(exc)[:300])
    print("%d tests passed" % (len(TESTS) - failed) if not failed else "%d of %d FAILED" % (failed, len(TESTS)))
    sys.exit(1 if failed else 0)
