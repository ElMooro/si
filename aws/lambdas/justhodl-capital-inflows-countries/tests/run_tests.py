"""justhodl-capital-inflows-countries offline tests: the reader, the sums, the names, the refusal rule, whole runs.
No network, no AWS.  The file here is made up, in the exact shape of the Treasury's (series, newest month first,
values as text).

Run: python3 aws/lambdas/justhodl-capital-inflows-countries/tests/run_tests.py
"""
import gzip
import io
import json
import os
import sys
import types
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))


class FakeS3:
    def __init__(self):
        self.store, self.puts, self.gets = {}, [], []

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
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

import cc_build as B            # noqa: E402
import cc_places as P           # noqa: E402
import lambda_function as L     # noqa: E402

NEWEST = (2026, 9)
PLACES = {"42609": "Japan", "41408": "China, Mainland", "13005": "United Kingdom", "36137": "Cayman Islands", "43001": "Korea, South", "19992": "Total Europe", "16713": "Euro Area", "99996": "Grand Total"}
EXTRA = ["Germany", "France", "Canada", "Brazil", "India", "Mexico", "Switzerland", "Ireland", "Luxembourg", "Belgium", "Taiwan", "Hong Kong", "Singapore", "Norway", "Saudi Arabia", "Israel", "Thailand",
         "Australia", "Netherlands", "Sweden", "Italy", "Spain", "Poland", "Philippines", "Colombia", "Chile", "Peru", "Kuwait", "United Arab Emirates", "Bermuda", "Bahamas", "Vietnam", "Malaysia", "Indonesia",
         "South Africa", "Egypt", "Turkey", "Austria", "Denmark", "Finland", "Portugal", "Greece", "Qatar", "Oman", "Iraq", "New Zealand", "Uruguay", "Panama", "Guatemala", "Morocco", "Nigeria", "Kazakhstan",
         "Ukraine", "Romania", "Hungary", "Argentina", "Jamaica", "Lebanon", "Pakistan", "Bahrain"]
for _i, _n in enumerate(EXTRA):
    PLACES[str(50000 + _i)] = _n


def months(n, year=NEWEST[0], month=NEWEST[1]):
    out = []
    for _ in range(n):
        out.append("%04d-%02d-01" % (year, month))
        month -= 1
        if month == 0:
            year, month = year - 1, 12
    return out


def series(family, code, values, status="A", start=NEWEST, name=None):
    name = name or PLACES.get(code, "Place " + code)
    return {"source_id": "%s_%s" % (family, code), "metadata": {"title": "%s: %s" % (family, name), "frequency": "M", "season": "NSA", "units": "Millions of Dollars", "notes": 'a note that says "series": [ in passing',
                                                               "additional": {"geography": {"name": name, "type": "country"}, "status": status, "tags": []}},
            "observations": [[d, v] for d, v in zip(months(len(values), *start), values)]}


def file_text(grand_last="186707.0", japan=None, extra=()):
    """A file of every place above: Japan in full, the rest with a total flow and a Treasury holding."""
    japan = japan or [str(1000.0 + i) for i in range(30)]                    # newest first: 1000, 1001, ...
    out = [series("for_lt_total_net", "42609", japan), series("for_lt_treas_net", "42609", ["-500.0"] * 30), series("for_lt_eqty_net", "42609", ["250.5"] * 30),
           series("for_treas_pos", "42609", [str(1100000.0 - 1000.0 * i) for i in range(30)]), series("us_lt_total_net", "42609", ["75.0"] * 30),
           series("for_lt_total_net", "99996", [grand_last] + ["100000.0"] * 29), series("for_lt_total_net", "19992", ["5000.0"] * 30), series("for_lt_total_net", "16713", ["4000.0"] * 30),
           series("for_lt_total_net", "10308", ["1.0"] * 30, status="D"), series("for_lt_total_valchg", "42609", ["9.0"] * 30), {"source_id": "nocode", "metadata": {}, "observations": []}]
    for code, name in PLACES.items():
        if code in ("42609", "99996", "19992", "16713"):
            continue
        out.append(series("for_lt_total_net", code, [str(float(len(name)))] * 30))
        out.append(series("for_treas_pos", code, [str(1000.0 * len(name))] * 30))
    out.extend(extra)
    return json.dumps({"releaseID": "3", "version": "2.0", "transmissionDt": "2026-11-13 13:19:06", "series": out})


def kept(text):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("cslt.json", text)
    return gzip.compress(buf.getvalue())


def research(sha="a" * 64, grand="186707", month="2026-09-01"):
    return {"sources": {"native_archive": {"evidence": {"key": "data/evidence/tic/x/%s.bin.gz" % sha, "sha256": sha, "first_received_at": "2026-11-18T21:30:12+00:00"}}},
            "measurements": {"FORLTTOTALNET99996": {"as_of": month, "current_vintage_totals": {"1": {"usd_million_decimal": grand}}}}}


def stage(text, **kw):
    FAKE.store.clear()
    del FAKE.puts[:]
    del FAKE.gets[:]
    r = research(**kw)
    FAKE.store[L.RESEARCH_KEY] = json.dumps(r).encode()
    FAKE.store[r["sources"]["native_archive"]["evidence"]["key"]] = kept(text)
    return r


def pointer(**kw):
    return L.pointer_of(research(**kw))


def test_reads_one_series_at_a_time_and_finds_the_real_list():
    text = file_text()
    got = list(B.series_of(text))
    assert len(got) == len(json.loads(text)["series"]) and got[0]["source_id"] == "for_lt_total_net_42609"     # a note that mentions "series": [ does not start the list
    assert B.header(text) == {"release": "3", "version": "2.0", "sent": "2026-11-13 13:19:06"}
    assert B.amount("2517.0") == 2517.0 and B.amount("-1,470.5") == -1470.5 and all(B.amount(x) is None for x in ("", ".", None, "NA", "nan", True))


def test_sums_need_every_month_and_nothing_is_filled_in():
    rows = [(d, float(i)) for i, d in enumerate(months(26))]                      # newest first: 0, 1, 2 ...
    assert B.run_sum(rows, 3) == 3.0 and B.run_sum(rows, 12) == 66.0 and B.run_sum(rows, 12, 12) == 210.0
    assert B.run_sum(rows[:11], 12) is None and B.run_sum(rows[:23], 12, 12) is None
    gap = rows[:5] + rows[6:]                                                       # one month missing
    assert B.run_sum(gap, 3) == 3.0 and B.run_sum(gap, 12) is None
    hole = [(d, None if i == 4 else v) for i, (d, v) in enumerate(rows)]
    assert B.run_sum(hole, 12) is None
    assert B.back(rows, 12) == 12.0 and B.back(gap, 5) is None and B.back(rows[:8], 12) is None
    lv = B.level_stats([(d, 1000.0 - 10.0 * i) for i, d in enumerate(months(14))])
    assert lv["last"] == 1000.0 and lv["chg3"] == 30.0 and lv["chg12"] == 120.0 and lv["pct12"] == round((1000.0 / 880.0 - 1) * 100, 2)
    # a newest month the Treasury has not filled is not the newest month
    r = B.rows_of({"observations": [["2026-09-01", ""], ["2026-08-01", "5.0"], ["2026-07-01", "4.0"], ["2026-07-01", "9.0"], ["bad", "1"], ["2026-06-15", "1"]]})
    assert r == [("2026-08-01", 5.0), ("2026-07-01", 4.0)]


def test_a_country_is_named_a_group_is_kept_apart_and_discontinued_series_are_not_read():
    doc = B.build(B.series_of(file_text()), {"release": "3"}, pointer(), "2026-11-29T00:00:00+00:00")
    by = {c["iso3"]: c for c in doc["countries"]}
    assert doc["as_of"] == "2026-09-01" and doc["counts"]["countries"] == len(PLACES) - 3 and not doc["unmapped"] and not doc["double"] and not doc["late"]
    assert by["JPN"]["name"] == "Japan" and by["CHN"]["name"] == "China, Mainland" and by["KOR"]["name"] == "Korea, South" and by["CYM"]["code"] == "36137" and by["GBR"]["code"] == "13005"
    assert sorted(g["name"] for g in doc["groups"]) == ["Euro Area", "Grand Total", "Total Europe"] and all("iso3" not in g for g in doc["groups"])
    assert doc["counts"]["skipped"]["discontinued"] == 1 and doc["counts"]["skipped"]["other_family"] == 1 and doc["counts"]["skipped"]["no_code"] == 1
    j = by["JPN"]
    assert j["flows"]["total"] == {"date": "2026-09-01", "last": 1000.0, "m3": 3003.0, "m12": 12066.0, "prior12": 12210.0, "n": 30, "from": "2024-04-01"}
    assert j["flows"]["treas"]["m12"] == -6000.0 and j["flows"]["eqty"]["last"] == 250.5 and j["flows"]["us_total"]["m3"] == 225.0 and "bills" not in j["flows"]
    assert j["holdings"]["all_treas"]["last"] == 1100000.0 and j["holdings"]["all_treas"]["chg12"] == 12000.0 and j["holdings"]["all_treas"]["chg3"] == 3000.0
    assert len(doc["months"]) == B.HISTORY_MONTHS and doc["months"][-1] == "2026-09-01" and j["hist"]["f_total"][-1] == 1000.0 and j["hist"]["f_total"][-30] == 1029.0 and j["hist"]["f_total"][0] is None
    assert doc["checks"]["grand_total_matches_research"] is True and B.check(doc) is None
    assert set(doc["measures"]["flows"]) == set(B.FLOWS) and "legal residence" in doc["quality"]


def test_a_late_country_is_listed_and_an_unknown_name_is_reported_not_guessed():
    late = series("for_lt_total_net", "70001", ["7.0"] * 20, start=(2026, 6), name="Iceland")
    odd = series("for_lt_total_net", "70002", ["3.0"] * 20, name="Atlantis")
    doc = B.build(B.series_of(file_text(extra=[late, odd])), {}, pointer(), "now")
    assert doc["late"] == [{"code": "70001", "name": "Iceland", "iso3": "ISL", "last": "2026-06-01"}] and next(c for c in doc["countries"] if c["iso3"] == "ISL")["late"] is True
    assert doc["unmapped"] == [{"code": "70002", "name": "Atlantis"}] and "Atlantis" in [g["name"] for g in doc["groups"]] and doc["counts"]["current"] == doc["counts"]["countries"] - 1
    # the grand total split by holder or issuer is a group, never a place and never "unmapped"
    splits = ["Held by U.S. Depository Institutions", "Issued by U.S. State & Local Government; Held by Foreign Officials", "Fund Shares", "U.S. Fund Shares; Held by Foreign Non-Officials",
              "Asset-Backed Securities", "U.S. Asset-Backed Securities held by Foreign Officials", "Foreign Official", "Foreign Non-Official", "Total IROs", "Total Regional Orgs.", "All Countries"]
    doc = B.build(B.series_of(file_text(extra=[series("for_lt_total_net", str(80000 + i), ["2.0"] * 13, name=n) for i, n in enumerate(splits)])), {}, pointer(), "now")
    assert not doc["unmapped"] and set(splits) <= set(g["name"] for g in doc["groups"]) and all(B.GROUP.match(n) for n in splits)
    assert not any(B.GROUP.match(n) for n in ("Japan", "China, Mainland", "United Kingdom", "United Arab Emirates", "Hong Kong", "Israel", "Iceland", "Ireland", "India", "Indonesia", "Fiji", "Honduras", "Uruguay", "Oman"))


def test_nothing_is_published_when_the_grand_total_is_not_the_research_engines():
    for kw in ({"grand": "186708"}, {"month": "2026-08-01"}, {"grand": None}):
        doc = B.build(B.series_of(file_text()), {}, pointer(**kw), "now")
        assert doc["checks"]["grand_total_matches_research"] is False and "grand total" in B.check(doc)
    few = B.build(B.series_of(json.dumps({"series": [series("for_lt_total_net", "42609", ["1.0"] * 13), series("for_lt_total_net", "99996", ["186707.0"] * 13)]})), {}, pointer(), "now")
    assert "countries are current" in B.check(few)
    two = B.build(B.series_of(file_text(extra=[series("for_lt_total_net", "70003", ["1.0"] * 13, name="Japan")])), {}, pointer(), "now")       # a second Japan
    assert "two rows for one country" in B.check(two)


def test_a_whole_run_writes_once_and_an_unchanged_file_writes_nothing():
    stage(file_text())
    out = L.lambda_handler({}, None)
    assert out["changed"] is True and out["current"] == len(PLACES) - 3 and out["matches_research"] is True and FAKE.puts == [L.OUT_KEY]
    doc = json.loads(FAKE.store[L.OUT_KEY])
    assert doc["schema"] == B.SCHEMA and doc["source"]["sha256"] == "a" * 64 and doc["source"]["series_in_file"] == len(json.loads(file_text())["series"]) and doc["source"]["kept_by"] == "justhodl-capital-inflows"
    del FAKE.puts[:]
    del FAKE.gets[:]
    again = L.lambda_handler({}, None)
    assert again["changed"] is False and FAKE.puts == [] and FAKE.gets == [L.RESEARCH_KEY, L.OUT_KEY]         # the same file: two small reads, no write, the 120 MB file not opened
    forced = L.lambda_handler({"force": True}, None)
    assert FAKE.puts == [L.OUT_KEY] and forced["changed"] is False
    del FAKE.puts[:]
    dry = L.lambda_handler({"dry_run": True}, None)
    assert dry["dry_run"] is True and FAKE.puts == []


def test_a_run_that_must_not_publish_raises_and_leaves_the_old_document():
    stage(file_text())
    L.lambda_handler({}, None)
    old = FAKE.store[L.OUT_KEY]
    r = stage(file_text(grand_last="1.0"), sha="b" * 64)
    FAKE.store[L.OUT_KEY] = old
    try:
        L.lambda_handler({}, None)
        raise AssertionError("published a grand total the research engine did not verify")
    except RuntimeError as exc:
        assert "nothing is published" in str(exc)
    assert FAKE.store[L.OUT_KEY] == old and FAKE.puts == []
    for bad in ({"sources": {}}, {"sources": {"native_archive": {"evidence": {"key": "data/other/x.bin.gz", "sha256": "c" * 64}}}}, {"sources": {"native_archive": {"evidence": {"key": "data/evidence/tic/../x", "sha256": "c" * 64}}}}):
        try:
            L.pointer_of(bad)
            raise AssertionError("accepted a file that is not the research engine's kept Treasury file")
        except RuntimeError:
            pass
    assert r


def test_the_engine_asks_no_provider():
    src = "".join(open(os.path.join(HERE, "..", "source", f), encoding="utf-8").read() for f in ("lambda_function.py", "cc_build.py", "cc_places.py"))
    for word in ("urllib", "http://", "https://", "socket", "requ" + "ests"):
        assert word not in src, word
    assert P.iso3("China, Mainland") == "CHN" and P.iso3("Korea, South") == "KOR" and P.iso3("Total Europe") is None and P.iso3("Cayman Islands") == "CYM"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
