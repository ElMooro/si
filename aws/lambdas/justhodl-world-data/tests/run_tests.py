"""justhodl-world-data offline tests: what is read from a World Bank zip and the IMF's file, what is kept apart, what is
left empty, whole runs.  No network, no AWS.  The files here are made up, in the exact shape of the banks' own.

Run: python3 aws/lambdas/justhodl-world-data/tests/run_tests.py
"""
from datetime import datetime, timezone
import csv
import gzip
import hashlib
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
        self.store, self.puts, self.gets, self.meta, self.flaky = {}, [], [], {}, set()

    def get_object(self, Bucket, Key):
        self.gets.append(Key)
        if Key in self.flaky:
            self.flaky.discard(Key)
            raise RuntimeError("the read was cut off")
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"Body": io.BytesIO(self.store[Key])}

    def head_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError("NoSuchKey")
        return {"ETag": '"%s"' % hashlib.md5(self.store[Key]).hexdigest(), "LastModified": datetime(2026, 8, 25, 11, 40, tzinfo=timezone.utc)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.store[Key] = Body if isinstance(Body, bytes) else Body.encode()
        self.meta[Key] = kw
        self.puts.append(Key)


FAKE = FakeS3()
boto3 = types.ModuleType("boto3")
boto3.client = lambda *a, **k: FAKE
sys.modules["boto3"] = boto3
botocore = types.ModuleType("botocore")
config = types.ModuleType("botocore.config")
config.Config = lambda **k: None
sys.modules["botocore"], sys.modules["botocore.config"] = botocore, config

import wd_build as B            # noqa: E402
import lambda_function as L     # noqa: E402

PLACES = [("USA", "United States", "North America", "High income"), ("DEU", "Germany", "Europe & Central Asia", "High income"), ("TUR", "Turkiye", "Europe & Central Asia", "Upper middle income"),
          ("CHI", "Channel Islands", "Europe & Central Asia", "High income"), ("WLD", "World", "", ""), ("EMU", "Euro area", "", "")]


def zip_of(code, name, head, table, note="What it measures.", org="An office", updated="2026-11-11", places=PLACES):
    data = io.StringIO()
    w = csv.writer(data)
    w.writerow(["Data Source", "World Development Indicators", ""])
    w.writerow([])
    w.writerow(["Last Updated Date", updated, ""])
    w.writerow([])
    w.writerow(["Country Name", "Country Code", "Indicator Name", "Indicator Code"] + head + [""])
    for key, cells in table.items():
        w.writerow([dict((p[0], p[1]) for p in places).get(key, key + " (unlisted)"), key, name, code] + cells + [""])
    mc = io.StringIO()
    w = csv.writer(mc)
    w.writerow(["Country Code", "Region", "IncomeGroup", "SpecialNotes", "TableName", ""])
    for k, nm, region, income in places:
        w.writerow([k, region, income, "", nm, ""])
    mi = io.StringIO()
    w = csv.writer(mi)
    w.writerow(["INDICATOR_CODE", "INDICATOR_NAME", "SOURCE_NOTE", "SOURCE_ORGANIZATION", ""])
    w.writerow([code, name, note, org, ""])
    z = io.BytesIO()
    with zipfile.ZipFile(z, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("Metadata_Indicator_API_%s_DS2_en_csv_v2_1.csv" % code, "﻿" + mi.getvalue())
        zf.writestr("API_%s_DS2_en_csv_v2_1.csv" % code, "﻿" + data.getvalue())
        zf.writestr("Metadata_Country_API_%s_DS2_en_csv_v2_1.csv" % code, "﻿" + mc.getvalue())
    return z.getvalue()


CPI = zip_of("FP.CPI.TOTL.ZG", "Inflation, consumer prices (annual %)", ["1960", "2022", "2023", "2024", "2025"],
             {"USA": ["", "8.00279982052121", "4.11633838374487", "2.94952520485207", ""], "DEU": ["", "6.9", "5.9", "2.3", "2.2"], "TUR": ["", "72.3", "53.9", "58.5", "34.9"],
              "CHI": ["", "", "", "", ""], "WLD": ["", "7.9", "5.7", "", ""], "ZZZ": ["", "1", "", "", ""]})


def test_a_world_bank_file_becomes_one_document_with_the_banks_own_words_and_figures():
    doc = B.wb_doc("FP.CPI.TOTL.ZG", B.wb_table(CPI))
    assert doc["schema"] == B.SCHEMA and doc["src"] == "wb" and doc["name"] == "Inflation, consumer prices (annual %)" and doc["note"] == "What it measures." and doc["org"] == "An office"
    assert doc["database"] == "World Development Indicators" and doc["updated"] == "2026-11-11" and doc["freq"] == "A"
    assert doc["periods"] == ["2022", "2023", "2024", "2025"], "1960 has no figure for anyone and is dropped; nothing in between is"
    assert doc["rows"] == {"USA": [8.00279982052121, 4.11633838374487, 2.94952520485207, None], "DEU": [6.9, 5.9, 2.3, 2.2], "TUR": [72.3, 53.9, 58.5, 34.9]}, "the figures as printed; an empty cell stays empty"
    assert doc["others"] == {"WLD": [7.9, 5.7, None, None], "ZZZ": [1, None, None, None]} and doc["names"] == {"WLD": "World", "ZZZ": "ZZZ (unlisted)"}, "aggregates and rows the World Bank gives no region to are kept apart"
    assert "CHI" not in doc["rows"], "an economy with no figure at all has no row"
    assert doc["counts"] == {"economies": 3, "others": 2, "best": 3, "best_period": "2024"}
    assert B.index_row(doc, "wb/FP.CPI.TOTL.ZG.json") == ["wb", "FP.CPI.TOTL.ZG", "Inflation, consumer prices (annual %)", "A", "2022", "2025", 3, 3, "2024", "wb/FP.CPI.TOTL.ZG.json"]
    assert B.places_of(B.wb_table(CPI)) == {"USA": ["United States", "North America", "High income"], "DEU": ["Germany", "Europe & Central Asia", "High income"],
                                             "TUR": ["Turkiye", "Europe & Central Asia", "Upper middle income"], "CHI": ["Channel Islands", "Europe & Central Asia", "High income"]}


def test_quarters_projections_and_files_with_nothing():
    q = B.wb_doc("DT.X", B.wb_table(zip_of("DT.X", "Debt", ["2025Q4", "2026Q1", "2026Q2", "bad", "20261"], {"USA": ["1.5", "", "2", "9", "9"], "DEU": ["", "3e3", ""]})))
    assert q["freq"] == "Q" and q["periods"] == ["2025Q4", "2026Q1", "2026Q2"] and q["rows"] == {"USA": [1.5, None, 2], "DEU": [None, 3000.0, None]}, "a heading that is not a period is not a period"
    p = B.wb_doc("SP.X", B.wb_table(zip_of("SP.X", "Population", ["2024", "2025", "2030", "2100"], {"USA": ["340", "342", "350", "400"], "DEU": ["84", "", "83", "70"], "TUR": ["", "86", "88", ""]}, updated="2025-07-01")))
    assert p["periods"] == ["2024", "2025", "2030", "2100"] and p["rows"]["USA"] == [340, 342, 350, 400]
    assert p["counts"]["best_period"] == "2025" and p["counts"]["best"] == 2, "how many economies have a figure is counted on periods not after the file's own date"
    assert B.wb_doc("E", B.wb_table(zip_of("E", "Empty", ["2024"], {"USA": [""], "WLD": [""]}))) is None
    assert B.wb_doc("A", B.wb_table(zip_of("A", "Aggregates only", ["2024"], {"WLD": ["5"]}))) is None, "a file with figures for aggregates only draws no map"
    assert [B.number(x) for x in ("", " ", "abc", "nan", "inf", "12", "12.0", "-3.5", "1e3", "0")] == [None, None, None, None, None, 12, 12.0, -3.5, 1000.0, 0]
    assert B.safe("per_si_allsi.cov_q1_tot") == "per_si_allsi.cov_q1_tot" and B.safe("A B/C") == "A~20B~2fC" and B.safe("1.0.HCount.1.90usd") == "1.0.HCount.1.90usd"
    long = B.wb_doc("L", B.wb_table(zip_of("L", "Long", ["2024"], {"USA": ["1"]}, note="n" * 5000, org="o" * 5000)))
    assert len(long["note"]) == B.NOTE_MAX and len(long["org"]) == B.ORG_MAX


def test_economies_are_told_by_the_world_banks_main_table_when_a_file_ships_none():
    bare = zip_of("DT.Y", "Debt service", ["2023", "2024"], {"USA": ["1", "2"], "TUR": ["", "5"], "WLD": ["9", ""], "QQQ": ["7", ""]}, places=[])
    assert B.wb_doc("DT.Y", B.wb_table(bare)) is None, "with no table of economies at all, nothing can be told apart"
    ref = B.places_of(B.wb_table(CPI))
    doc = B.wb_doc("DT.Y", B.wb_table(bare), None, ref)
    assert doc["rows"] == {"USA": [1, 2], "TUR": [None, 5]} and doc["others"] == {"WLD": [9, None], "QQQ": [7, None]} and doc["names"] == {"WLD": "WLD (unlisted)", "QQQ": "QQQ (unlisted)"}
    # a file that prints an economy twice: the row with more figures stands, whichever comes first
    twice = B.wb_table(zip_of("T", "Twice", ["2023", "2024"], {"USA": ["1", "2"]}))
    twice["rows"] = [["United States", "USA", "Twice", "T", "", "5", ""], ["United States", "USA", "Twice", "T", "1", "2", ""], ["United States", "USA", "Twice", "T", "", "9", ""]]
    assert B.wb_doc("T", twice)["rows"] == {"USA": [1, 2]}


def weo(extra_series=""):
    def series(area, ind, pts, scale="0", freq="A"):
        return '<Series COUNTRY="%s" INDICATOR="%s" FREQUENCY="%s" COUNTRY_UPDATE_DATE="9/26/2025" OVERLAP="OL" DECIMALS_DISPLAYED="3" SCALE="%s">%s</Series>' % (
            area, ind, freq, scale, "".join('<Obs TIME_PERIOD="%s" OBS_VALUE="%s"/>' % kv for kv in pts))
    body = ""
    areas = ["A%02d" % i for i in range(40)] + ["USA", "KOS", "WBG"]
    for a in areas:
        body += series(a, "PCPIPCH", [("2024", "2.5"), ("2025", "3.0"), ("2026", "2.2"), ("2031", "2.0")]) + series(a, "NGDPD", [("2025", "100.5"), ("2026", "110")], scale="9")
    body += series("G001", "PCPIPCH", [("2024", "5.7"), ("2026", "4.1")]) + series("GX123", "PCPIPCH", [("2025", "1.9")]) + series("G777", "PCPIPCH", [("2025", "1")])
    body += series("USA", "LE", [("2025", "160")], scale="6") + series("USA", "ZZ_UNKNOWN", [("2025", "1")]) + series("USA", "LUR", [("2025M01", "4")], freq="M") + series("USA", "PCPIEPCH", [])
    return ('<?xml version=\'1.0\' encoding=\'UTF-8\'?><message:StructureSpecificData><message:Header><message:Structure><common:StructureUsage><Ref agencyID="IMF.RES" id="WEO" version="9.0.0"/>'
            '</common:StructureUsage></message:Structure></message:Header><message:DataSet action="Replace" PUBLISHER="IMF" UPDATE_DATE="2026-04-15T13:00:00Z" PUBLICATION_DATE="2026-04-14T13:00:00Z" '
            'CONTACT_POINT="DO-NOT-COPY" ACCESS_SHARING_LEVEL="PUBLIC_OPEN">' + body + extra_series + "</message:DataSet></message:StructureSpecificData>")


def test_the_imf_file_becomes_one_document_per_named_indicator_with_groups_apart_and_projections_said():
    docs, skipped, head = B.imf_docs(weo())
    by = {d["id"]: d for d in docs}
    assert sorted(by) == ["NGDPD", "PCPIPCH"] and skipped == {"LE": 1, "ZZ_UNKNOWN": 1}, "an indicator the IMF's list does not name, or one with too few areas, has no document"
    d = by["PCPIPCH"]
    assert d["name"] == "Inflation, average consumer prices (percent change)" and d["src"] == "imf" and d["periods"] == ["2024", "2025", "2026", "2031"] and d["freq"] == "A"
    assert d["rows"]["USA"] == [2.5, 3.0, 2.2, 2.0] and "XKX" in d["rows"] and "PSE" in d["rows"] and "KOS" not in d["rows"] and "WBG" not in d["rows"], "Kosovo and the West Bank and Gaza take the World Bank's codes"
    assert d["others"] == {"G001": [5.7, None, 4.1, None], "GX123": [None, 1.9, None, None], "G777": [None, 1, None, None]} and d["names"] == {"G001": "World", "GX123": "Other advanced economies", "G777": "G777"}
    assert d["projection_from"] == "2026" and d["updated"] == "2026-04-14" and "Figures from 2026 on are the IMF's projections" in d["note"]
    assert d["counts"] == {"economies": 43, "others": 3, "best": 43, "best_period": "2025"}, "coverage is counted on years before the projections"
    assert by["NGDPD"]["scale"] == 9 and by["PCPIPCH"]["scale"] == 0
    assert head == {"publication_date": "2026-04-14T13:00:00Z", "update_date": "2026-04-15T13:00:00Z", "flow": "IMF.RES:WEO(9.0.0)"}
    assert "DO-NOT-COPY" not in json.dumps([docs, skipped, head]), "nothing of the data set's header but its two dates and its name is read"
    assert set(B.IMF_NAMES) >= set(i for g in B.FEATURED if g[1] == "imf" for i in g[2]) and len(B.IMF_NAMES) == 44 and len(B.IMF_GROUPS) == 13


BIG = [("E%03d" % i, "Economy %d" % i, "Some region", "High income") for i in range(160)]


def bank(codes):
    FAKE.store.clear()
    FAKE.meta.clear()
    have = {}
    L.MIN_PLACES = 150
    FAKE.store[L.WB_BANK + "src/%s.zip" % B.REFERENCE] = zip_of(B.REFERENCE, "Population, total", ["2024", "2025"], dict([("USA", ["340", "342"]), ("WLD", ["8100", "8200"])] + [(p[0], ["1", "2"]) for p in BIG]), places=PLACES + BIG)
    have[B.REFERENCE] = {"status": "fresh", "bytes": 9, "sha": "pop1", "checked": "2026-11-16T01:20:24+00:00"}
    for i in range(1200):
        code = "X.%04d" % i
        FAKE.store[L.WB_BANK + "src/%s.zip" % code] = zip_of(code, "Series %d" % i, ["2023", "2024"], {"USA": [str(i), str(i + 1)], "DEU": ["", "2"], "WLD": ["3", ""]}) if i < 6 else b"not a zip" if i == 6 else None
        have[code] = {"status": "fresh", "bytes": 10, "sha": "s%d" % i, "checked": "2026-11-16T01:20:24+00:00"}
    for k in [k for k, v in FAKE.store.items() if v is None]:
        del FAKE.store[k]
    FAKE.store[L.WB_BANK + "src/FP.CPI.TOTL.ZG.zip"] = CPI
    have["FP.CPI.TOTL.ZG"] = {"status": "fresh", "bytes": len(CPI), "sha": "cpi1", "checked": "2026-11-16T01:20:24+00:00"}
    FAKE.store[L.WB_BANK + "src/E.MPTY.zip"] = zip_of("E.MPTY", "Empty", ["2024"], {"USA": [""]})
    have["E.MPTY"] = {"status": "fresh", "bytes": 5, "sha": "e1", "checked": "x"}
    keep = {c: have[c] for c in codes} if codes else have
    FAKE.store[L.WB_BANK + "_state/state.json"] = json.dumps({"version": "1.1.1", "phase": "COMPLETE", "have": keep}).encode()
    FAKE.store[L.WB_BANK + "catalog.json.gz"] = gzip.compress(json.dumps({"indicators": [{"id": c, "name": "Catalogue name of " + c} for c in keep]}).encode())
    FAKE.store[L.IMF_FILE] = gzip.compress(weo().encode())
    del FAKE.puts[:]
    del FAKE.gets[:]
    return keep


def read(key):
    body = FAKE.store[key]
    return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)


def test_a_whole_run_converts_what_the_bank_changed_and_a_quiet_day_writes_nothing():
    have = bank(None)
    out = L.lambda_handler({}, None)
    # 1,200 X series: 6 real, 1 not a zip, the rest missing; plus the reference file, CPI and an empty one
    assert out["bank_indicators"] == 1203 and out["waiting"] == 1203 and out["converted"] == 1203 and out["left"] == 0 and out["empty"] == 1 and out["errors"] == 1194, out
    assert out["wb_indexed"] == 8 and out["imf_indexed"] == 2 and out["indexed"] == 10 and out["imf"]["read"] is True and out["imf"]["indicators"] == 2 and out["changed"] is True
    docs = sorted(k for k in FAKE.puts if k.startswith(L.OUT + "wb/") or k.startswith(L.OUT + "imf/"))
    assert len(docs) == 10 and L.OUT + "wb/FP.CPI.TOTL.ZG.json" in docs and L.OUT + "imf/PCPIPCH.json" in docs
    assert FAKE.puts[-3:] == [L.LIST_KEY, L.INDEX_KEY, L.STATE_KEY], "the list, the index and the ledger are written last, after every document"
    assert all(FAKE.meta[k].get("ContentEncoding") == "gzip" and FAKE.meta[k].get("ContentType") == "application/json" for k in docs + [L.INDEX_KEY, L.LIST_KEY])
    assert not L.STATE_KEY.endswith(".json") and not L.STATE_KEY.endswith(".html"), "the ledger is not a document the site hands out"
    cpi = read(L.OUT + "wb/FP.CPI.TOTL.ZG.json")
    assert cpi["rows"]["TUR"] == [72.3, 53.9, 58.5, 34.9] and cpi["bank"] == {"sha": "cpi1", "checked": "2026-11-16T01:20:24+00:00"}
    idx = read(L.INDEX_KEY)
    lst = read(L.LIST_KEY)
    assert idx["list"] == {"key": L.LIST_KEY, "cols": B.INDEX_COLS, "rows": 10} and lst["cols"] == B.INDEX_COLS and len(lst["rows"]) == 10 and "rows" not in idx, "the long list is its own document; the index stays small"
    assert idx["counts"] == {"indicators": 10, "wb": 8, "imf": 2, "wb_in_bank": 1203, "wb_left": 0, "wb_without_a_figure": 1, "wb_unreadable": 1194}
    assert idx["places"]["CHI"] == ["Channel Islands", "Europe & Central Asia", "High income"] and "WLD" not in idx["places"] and idx["imf_recoded"] == {"KOS": "XKX", "WBG": "PSE"}
    assert idx["featured"][0]["items"][0] == ["imf", "PCPIPCH", "Inflation, average consumer prices (percent change)"] and ["wb", "FP.CPI.TOTL.ZG", "Inflation, consumer prices (annual %)"] in idx["featured"][1]["items"]
    assert idx["sources"]["imf"]["published"] == "2026-04-14" and "DO-NOT-COPY" not in json.dumps(idx)
    # a quiet day
    del FAKE.puts[:]
    again = L.lambda_handler({}, None)
    assert again["waiting"] == 0 and again["converted"] == 0 and again["imf"]["read"] is False and again["changed"] is False and FAKE.puts == [], "neither bank changed: nothing is written"
    # the bank changes one file
    st = json.loads(FAKE.store[L.WB_BANK + "_state/state.json"])
    st["have"]["X.0002"]["sha"] = "new"
    FAKE.store[L.WB_BANK + "_state/state.json"] = json.dumps(st).encode()
    FAKE.store[L.WB_BANK + "src/X.0002.zip"] = zip_of("X.0002", "Series 2 revised", ["2023", "2024", "2025"], {"USA": ["2", "3", "4"]})
    third = L.lambda_handler({}, None)
    assert third["waiting"] == 1 and third["converted"] == 1 and third["errors"] == 0 and FAKE.puts == [L.OUT + "wb/X.0002.json", L.LIST_KEY, L.INDEX_KEY, L.STATE_KEY]
    assert read(L.OUT + "wb/X.0002.json")["name"] == "Series 2 revised" and [r for r in read(L.LIST_KEY)["rows"] if r[1] == "X.0002"][0][5] == "2025"
    # the IMF's file changes
    FAKE.store[L.IMF_FILE] = gzip.compress(weo('<Series COUNTRY="USA" INDICATOR="BCA" FREQUENCY="A" SCALE="9"><Obs TIME_PERIOD="2025" OBS_VALUE="-1"/></Series>').encode())
    del FAKE.puts[:]
    fourth = L.lambda_handler({}, None)
    assert fourth["converted"] == 0 and fourth["imf"]["read"] is True and FAKE.puts == [L.OUT + "imf/NGDPD.json", L.OUT + "imf/PCPIPCH.json", L.LIST_KEY, L.INDEX_KEY, L.STATE_KEY]


def test_a_dry_run_a_limit_and_a_run_out_of_time():
    bank(None)
    dry = L.lambda_handler({"dry_run": True, "limit": 5}, None)
    assert dry["dry_run"] is True and dry["converted"] == 5 and dry["waiting"] == 1203 and FAKE.puts == [], "a dry run writes nothing at all"
    part = L.lambda_handler({"limit": 3}, None)
    assert part["converted"] == 3 and part["left"] == 1200 and read(L.INDEX_KEY)["counts"]["wb_left"] == 1200
    rest = L.lambda_handler({}, None)
    assert rest["waiting"] == 1200 and rest["converted"] == 1200 and rest["left"] == 0, "the next run carries on where the last stopped"
    bank(None)
    keep = L.BUDGET_S
    try:
        L.BUDGET_S = -1
        late = L.lambda_handler({}, None)
    finally:
        L.BUDGET_S = keep
    assert late["converted"] == 0 and late["left"] == 1203 and late["imf"]["read"] is True and read(L.INDEX_KEY)["counts"] == dict(read(L.INDEX_KEY)["counts"], wb=0, imf=2, wb_left=1203)


def test_a_read_that_failed_on_the_way_is_tried_again_and_a_file_that_does_not_open_is_not():
    bank(None)
    FAKE.flaky.add(L.WB_BANK + "src/X.0003.zip")
    out = L.lambda_handler({}, None)
    assert out["to_try_again"] == 1 and out["converted"] == 1202 and out["left"] == 1 and out["wb_indexed"] == 7 and out["errors"] == 1194
    nxt = L.lambda_handler({}, None)
    assert nxt["waiting"] == 1 and nxt["converted"] == 1 and nxt["errors"] == 0 and nxt["left"] == 0 and nxt["wb_indexed"] == 8, "only the one that failed on the way is read again"
    assert L.lasting(zipfile.BadZipFile("x")) and L.lasting(KeyError("NoSuchKey")) and not L.lasting(RuntimeError("timeout")) and not L.lasting(OSError("reset"))


def test_nothing_is_published_without_the_table_of_economies():
    bank(None)
    FAKE.store[L.WB_BANK + "src/%s.zip" % B.REFERENCE] = zip_of(B.REFERENCE, "Population, total", ["2025"], {"USA": ["342"]})
    try:
        L.lambda_handler({}, None)
        raise AssertionError("published without the World Bank's table of economies")
    except RuntimeError as exc:
        assert "table of economies" in str(exc)
    assert FAKE.puts == []


def test_nothing_is_published_from_a_bank_whose_state_is_not_whole():
    bank(["FP.CPI.TOTL.ZG", "E.MPTY"])
    try:
        L.lambda_handler({}, None)
        raise AssertionError("published from a bank state of two indicators")
    except RuntimeError as exc:
        assert "nothing is published" in str(exc)
    assert FAKE.puts == []


def test_the_engine_asks_no_provider_and_starts_no_engine():
    src = "".join(open(os.path.join(HERE, "..", "source", f), encoding="utf-8").read() for f in ("lambda_function.py", "wd_build.py"))
    for word in ("urllib", "http://", "https://", "socket", "requ" + "ests", ".invoke(", "put_events", "CONTACT"):
        assert word not in src, word
    assert src.count("s3.put_object(") == 2, "documents, the list and the index through one call, the ledger through another"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
