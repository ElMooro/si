"""Tests of the emerging and frontier market baskets.  Made-up numbers only; no network, no bucket."""
import gzip
import io
import json
import os
import random
import sys
import zipfile
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import eb_bonds as B  # noqa: E402
import eb_build as E  # noqa: E402
import eb_core as C  # noqa: E402
import eb_holdings as H  # noqa: E402
import eb_lists as L  # noqa: E402
import lambda_function as F  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def near(a, b, eps=1e-6):
    assert a is not None and abs(a - b) <= eps, (a, b)


def weekdays(a, b):
    d, out = date.fromisoformat(a), []
    while d.isoformat() <= b:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


# ------------------------------------------------------------------------------------------------ the arithmetic
@test
def basket_is_equal_weight_and_set_back_each_month():
    days = ["2020-01-31", "2020-02-14", "2020-02-29", "2020-03-31"]
    px = {"A": (days, [1.0, 1.1, 1.2, 1.2]), "B": (days, [2.0, 2.0, 2.0, 1.0])}
    b = C.basket(px, lambda m: ["A", "B"], "2020-01", "2020-03-31", "2020-02", days)
    near(b["v"][1], 105.0)
    near(b["v"][2], 110.0)
    near(b["v"][3], 110.0 * (1.0 + 0.5) / 2)                 # equal again at the end of February
    assert b["n"] == [2, 2, 2, 2] and b["missing"][-1] == 0


@test
def a_member_without_a_quote_is_left_out_and_counted():
    days = ["2020-01-31", "2020-02-29", "2020-03-31"]
    px = {"A": (days, [1.0, 1.2, 1.2]), "B": (days[:1], [2.0])}
    b = C.basket(px, lambda m: ["A", "B", "C"], "2020-01", "2020-03-31", "2030-01", [])
    near(b["v"][-1], 120.0)
    assert b["n"][-1] == 1 and b["missing"][-1] == 2


@test
def a_member_counts_only_while_it_stands_on_the_list():
    on = lambda m: sorted(c for c, _k in C.members_on(L.EM, m))                       # noqa: E731
    assert "RUS" in on("2022-02") and "RUS" not in on("2022-03")
    assert "ARG" not in on("2015-01") and "ARG" in on("2020-01") and "ARG" not in on("2022-01")
    assert "KWT" in on("2020-12") and "KWT" not in on("2020-11")
    fr = [c for c, _k in C.members_on(L.FM, "2020-11")]
    assert "KWT" in fr and "NGA" in fr and "NGA" not in [c for c, _k in C.members_on(L.FM, "2024-03")]
    for m in C.months_between("1995-01", "2026-12"):                                  # never on both lists at once
        assert not set(on(m)) & {c for c, _k in C.members_on(L.FM, m)}, m


@test
def bad_prints_go_and_crises_stay():
    r = random.Random(4)
    v, s = 10.0, []
    for d in weekdays("2020-01-01", "2020-12-31"):
        v *= 1 + r.gauss(0, 0.003)
        s.append((d, v))
    bad = list(s)
    bad[150] = (bad[150][0], bad[150][1] * 1.4)
    out, gone = C.clean_prints(bad)
    assert gone == [bad[150][0]] and len(out) == len(s) - 1
    crash = s[:150] + [(d, x * 1.3) for d, x in s[150:]]                              # it stays: a devaluation
    assert C.clean_prints(crash)[1] == []


@test
def daily_closes_begin_only_once_they_agree_with_the_bis():
    month = [("%04d-%02d-28" % (y, m), 10.0) for y in (2007, 2008, 2009) for m in range(1, 13)]
    daily = [(d, 7.0 if d < "2008-07-01" else 10.0) for d in weekdays("2008-01-01", "2009-12-31")]
    s, cut = C.join(month, daily)
    assert cut == "2008-07" and all(abs(v - 10) < 1e-9 for _d, v in s)


@test
def moves_and_year_change_read_the_right_days():
    d = weekdays("2019-01-01", "2020-12-31")
    v = [100.0 + i for i in range(len(d))]
    q = C.moves(d, v)
    near(q["1Y"], (v[-1] / v[d.index("2019-12-31")] - 1) * 100)
    near(q["YTD"], q["1Y"])
    near(q["1D"], (v[-1] / v[-2] - 1) * 100)
    near(C.moves(d, v, "diff")["1D"], 1.0)
    near(C.year_change(d, v)[-1][1], q["1Y"])


@test
def warning_test_finds_a_planted_edge_and_not_a_random_one():
    r = random.Random(11)
    ms = C.months_between("1995-01", "2026-06")
    spx, sig, lv, fall = {}, {}, 100.0, set()
    for k in range(14, len(ms), 17):                                                  # a fall every 17 months
        fall |= {ms[k], ms[min(k + 1, len(ms) - 1)]}
    g = 100.0
    for i, m in enumerate(ms):
        lv *= 0.92 if m in fall else 1.015
        spx[m] = lv
        soon = any(x in fall for x in ms[i + 1:i + 3])
        g *= 0.90 if soon else 1.02 + r.gauss(0, 0.002)
        sig[m] = g
    t = C.warn_test(sig, spx)
    assert t["drop"]["verdict"] == "edge", t["drop"]
    noise, x = {}, 100.0
    for m in ms:
        x *= 1 + r.gauss(0, 0.02)
        noise[m] = x
    assert C.warn_test(noise, spx)["year"]["verdict"] != "edge"


# ------------------------------------------------------------------------------------------------ bonds
def bond(k, iso, price, coupon=6.0, y=7.0, value=100.0, mat="2036-01-01", sec="S"):
    return [k, iso, sec, coupon, mat, price, y, 6.0, value]


CURVE = {d: {"1Y": 4.0, "5Y": 4.0, "10Y": 4.5, "30Y": 5.0} for d in weekdays("2023-12-01", "2026-12-31")}


@test
def country_return_is_price_and_interest_of_the_bonds_held_on_both_days():
    a = {"x": bond("x", "KEN", 100.0), "gone": bond("gone", "KEN", 50.0, value=1000.0)}
    b = {"x": bond("x", "KEN", 101.0), "new": bond("new", "KEN", 10.0)}
    r, n = B.country_return(a, b, 365)
    near(r, 1.07)
    assert n == 1
    r, _ = B.country_return({"x": bond("x", "LBN", 20.0)}, {"x": bond("x", "LBN", 22.0)}, 365)
    near(r, 1.1)                                                                     # no interest on a bond in default


@test
def spread_is_against_the_treasury_of_the_same_maturity_and_leaves_out_defaulted_bonds():
    ust = lambda d, y: B.treasury(CURVE, sorted(CURVE), d, y)                         # noqa: E731
    near(ust("2026-01-02", 7.5), 4.25)
    near(ust("2026-01-03", 7.5), 4.25)                                               # a Saturday reads Friday
    assert ust("2023-01-02", 5) is None
    q = B.country_yield({"x": bond("x", "KEN", 95.0, y=9.0, mat="2036-01-02"), "d": bond("d", "KEN", 30.0, y=45.0)}, "2026-01-02", ust)
    near(q["y"], 9.0)
    near(q["s"], 4.5, 0.01)
    assert q["low"] == 1 and q["n"] == 2
    assert B.country_yield({"d": bond("d", "LBN", 30.0, y=45.0)}, "2026-01-02", ust)["y"] is None


def fake_bank(days, up=1.004):
    r, bank = random.Random(2), {}
    em, fm = ["BRA", "MEX", "TUR", "IDN", "PHL", "COL", "PER"], ["KEN", "NGA", "PAK", "GHA", "LKA", "SEN", "AGO"]
    for i, d in enumerate(days):
        bank[d] = [bond(c + str(k), c, 90.0 * (up if c in em else 1.008) ** i, y=6.0 if c in em else 10.0, value=100.0 + r.random()) for c in em + fm for k in range(2)]
        bank[d].append(bond("agency", "CHN", 100.0, sec="A"))
    return bank


@test
def the_two_groups_are_kept_apart_and_start_at_five_countries():
    days = [C.month_end(m) for m in C.months_between("2024-01", "2025-11")]
    t = B.build([fake_bank(days), {}], CURVE)
    assert "CHN" not in t["idx"]                                                     # a state company is not a government
    f = B.bond_basket(t, L.frontier_bond, "2025-12")
    e = B.bond_basket(t, lambda c, m: not L.frontier_bond(c, m), "2025-12")
    assert f["n"][-1] == 7 and e["n"][-1] == 7 and f["v"][-1] > e["v"][-1] > 100
    y = B.group_yields(t, L.frontier_bond)
    near(y[-1][1]["y"], 10.0)
    assert y[-1][1]["low"] == 0
    assert B.bond_basket(B.build([{d: r[:6] for d, r in fake_bank(days).items()}, {}], CURVE), L.frontier_bond, "2025-12") is None


@test
def a_bond_in_both_funds_counts_once():
    d = "2025-11-28"
    assert len(B.merged([{d: [bond("x", "KEN", 90)]}, {d: [bond("x", "KEN", 90), bond("y", "KEN", 80)]}], d)["KEN"]) == 2


@test
def frontier_bond_list_changes_in_may_2025():
    assert L.frontier_bond("ARG", "2025-05") and not L.frontier_bond("ARG", "2025-04")
    assert L.frontier_bond("CRI", "2025-04") and not L.frontier_bond("CRI", "2025-05")
    assert L.frontier_bond("KEN", "2012-01") and not L.frontier_bond("BRA", "2026-01")
    for c in L.NEX_BOTH + L.NEX_ADDED + L.NEX_GONE:
        assert c in L.COUNTRY, c
    for c, k, _s in L.EM + L.FM:
        assert c in L.COUNTRY and k in L.CCY_NAME and c in L.AREA, c


@test
def holdings_reader_keeps_bonds_with_a_price():
    def col(*v):
        return {"value": list(v)}
    p = {"asOfDate": {"value": 20261221}, "issueName": col("KENYA", "CASH", "BRAZIL", "ATLANTIS"), "isin": col("K1", None, "B1", "A1"), "countryOfRisk": col("Kenya", "United States", "Brazil", "Atlantis"),
         "sectorName": col("Sovereign", "Cash", "Sovereign", "Sovereign"), "assetClass": col("Fixed Income", "Cash", "Fixed Income", "Fixed Income"), "couponRate": col(8, 0, 5, 1), "maturityDate": col("20340101", "", "20300101", "20300101"),
         "unitPrice": col(97.5, 100, 0, 5), "yieldToMaturity": col(8.4, 0, 5, 5), "modifiedDuration": col(5, 0, 3, 3), "marketValue": col(1000, 5, 100, 5)}
    day, rows, odd = H.read({"componentsByNameMap": {"holdings": {"containersByNameMap": {"all": {"dataPointsByNameMap": p}}}}})
    assert day == "2026-12-21" and [r[0] for r in rows] == ["K1"] and odd == {"Atlantis": 1}
    assert rows[0] == ["K1", "KEN", "S", 8, "2034-01-01", 97.5, 8.4, 5, 1000]
    assert H.url("EMB", "2026-12-21").endswith("&asOfDate=20261221")


@test
def old_files_without_a_sector_are_read_by_the_later_label_or_the_issuers_name():
    def col(*v):
        return {"value": list(v)}
    p = {"asOfDate": {"value": 20120629}, "issueName": col("KENYA REPUBLIC OF (GOVERNMENT)", "SINOPEC GROUP OVERSEAS", "BANCO DO BRASIL", "CASH"), "isin": col("K1", "C1", "B1", "U"),
         "countryOfRisk": col("Kenya", "China", "Brazil", "United States"), "sectorName": col("Kenya", "China", "Government Related", "Cash"), "assetClass": col("Fixed Income", "Fixed Income", "Fixed Income", "Cash"),
         "couponRate": col(8, 5, 5, 0), "maturityDate": col("20240101", "20240101", "20240101", ""), "unitPrice": col(97, 98, 99, 1), "yieldToMaturity": col(8, 5, 5, 0), "duration": col(5, 5, 5, 0), "marketValue": col(10, 10, 10, 10)}
    q = {"componentsByNameMap": {"holdings": {"containersByNameMap": {"all": {"dataPointsByNameMap": p}}}}}
    assert {r[0]: r[2] for r in H.read(q, H.labels([{"2016-01-29": [bond("B1", "BRA", 100)]}]))[1]} == {"K1": "S", "C1": "A", "B1": "S"}
    p["asOfDate"] = {"value": 20260629}
    assert H.read(q)[1] == []                                                         # a new file must carry its sector


@test
def a_short_hole_is_one_step_and_a_long_one_starts_the_line_again():
    d = [C.month_end(m) for m in C.months_between("2015-01", "2016-12") + C.months_between("2017-07", "2018-03")]
    s = B.steps(d, "2025-12")
    assert ("2016-12-31", ["2017-07-31"]) in s and s[0][0] == "2015-01-31"
    d = [C.month_end(m) for m in C.months_between("2008-01", "2008-08") + C.months_between("2015-01", "2015-04")]
    assert B.steps(d, "2025-12")[0][0] == "2015-01-31"


# ------------------------------------------------------------------------------------------------ readers
def workbook(rows):
    words = sorted({v for r in rows for v in r if isinstance(v, str)})
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("xl/sharedStrings.xml", "<sst>" + "".join("<si><t>%s</t></si>" % w for w in words) + "</sst>")
        z.writestr("xl/worksheets/sheet1.xml", "<sheetData>" + "".join('<row r="%d">' % (i + 1) + "".join(
            '<c r="%s%d" s="1" t="s"><v>%d</v></c>' % ("ABCD"[j], i + 1, words.index(v)) if isinstance(v, str) else '<c r="%s%d" s="1"><v>%s</v></c>' % ("ABCD"[j], i + 1, v)
            for j, v in enumerate(r)) + '<c r="D%d" s="1"/></row>' % (i + 1) for i, r in enumerate(rows)) + "</sheetData>")
    return b.getvalue()


@test
def readers():
    assert F.embi_rows(workbook([["EMBI"], ["Fecha", "Global", "LATINO"], [39384, 2.1, 3.0], [39385, "N/A", 3.0]])) == [("2007-10-29", 2.1)]
    q = F.bis_csv("FREQ,REF_AREA,COLLECTION,TIME_PERIOD,OBS_VALUE\nM,BR,E,1995-01,0.84\nM,BR,A,1995-01,0.9\nM,BR,E,1995-02,NaN\n")
    assert q == {"BR": {"1995-01": 0.84}}
    x = b'<m:DataSet><Series COUNTRY="KEN" INDICATOR="GSTBILY_RT" FREQUENCY="M"><Obs TIME_PERIOD="2026-M05" OBS_VALUE="8.2"/><Obs TIME_PERIOD="2026-M06" OBS_VALUE="8.1" /></Series></m:DataSet>'
    assert F.imf_xml(x) == {"KEN": [["2026-05", 8.2], ["2026-06", 8.1]]}
    y = json.dumps({"chart": {"result": [{"timestamp": [1798000000, 1798086400], "indicators": {"adjclose": [{"adjclose": [None, 12.5]}]}}]}})
    assert F.yahoo_rows(y) == [[datetime.fromtimestamp(1798086400, timezone.utc).strftime("%Y-%m-%d"), 12.5]]


# ------------------------------------------------------------------------------------------------ the whole engine on a fake bucket
def fake_world():
    r = random.Random(7)
    days = weekdays("2008-01-01", "2026-12-22")
    ms = C.months_between("1994-12", "2026-12")
    store, paths = {}, {}
    for iso, ccy, _s in L.EM + L.FM:
        v, me = 10.0 + r.random(), {}
        dl = []
        for m in ms:
            if m < "2008-01":
                v *= 1 + r.gauss(0.002, 0.02)
                me[m] = v
        for d in days:
            v *= 1 + r.gauss(0.0001, 0.004)
            dl.append((d, v))
            me[d[:7]] = v
        paths[iso] = me
        store.setdefault(F.FMP % ccy, [{"date": d, "close": round(x, 6)} for d, x in dl])
    areas = {}
    for iso, me in paths.items():
        ccy = next(k for c, k, _s in L.EM + L.FM if c == iso)
        f = L.EURO_RATE.get(ccy, 1)
        late = {m: v / f for m, v in me.items() if m >= "2000-01"}
        areas[L.AREA[iso]] = {"E": {"d": [m + "-01" for m in late], "v": list(late.values())}}
    store[F.BIS] = {"areas": areas}
    store[F.BANK + "bis_early.json.gz"] = {"on": "2026-12-23", "v": dict({L.AREA[i]: {m: v / L.EURO_RATE.get(next(k for c, k, _s in L.EM + L.FM if c == i), 1) for m, v in me.items() if m < "2000-03"} for i, me in paths.items()},
                                                                       **{"X%d" % k: {} for k in range(60)})}
    store[F.CURVE] = {"rows": {d: {"1Y": 4.0, "5Y": 4.0, "10Y": 4.5, "30Y": 5.0} for d in weekdays("2007-12-01", "2026-12-22")}}
    sp, v = [], 400.0
    for d in weekdays("1990-01-01", "2026-12-22"):
        v *= 1 + r.gauss(0.0003, 0.01)
        sp.append((d, v))
    store[F.SPX] = {"d": [d for d, _ in sp], "c": [x for _, x in sp]}
    hd = [C.month_end(m) for m in C.months_between("2010-01", "2025-11")] + weekdays("2025-12-01", "2026-12-18")
    store[F.BANK + "h/EMB.json.gz"] = fake_bank(hd, 1.001)
    store[F.BANK + "h/EMHY.json.gz"] = {}
    store[F.BANK + "h/LEMB.json.gz"] = {d: [bond("l" + c, c, 100, y=7.0) for c in ("BRA", "MEX", "IDN", "THA", "POL", "PER")] for d in hd[::20] + hd[-1:]}
    return store


class S3:
    def __init__(self, store):
        self.store, self.put = store, {}

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.store[Key]).encode())}

    def put_object(self, Bucket, Key, Body, **kw):
        self.put[Key] = json.loads(gzip.decompress(Body))
        self.store[Key] = self.put[Key]


def fake_http(asked):
    def f(url, *a, **k):
        asked.append(url)
        if "yahoo" in url:
            r = random.Random(url[50:62])
            first = "1995-01-02" if any(t in url for t in E.EARLY_FUNDS) else "2022-03-07" if "0P0" in url else "2008-01-02"
            ds, v = weekdays(first, "2026-12-22"), 10.0
            out = []
            for _d in ds:
                v *= 1 + r.gauss(0.0002, 0.004)
                out.append(v)
            return json.dumps({"chart": {"result": [{"timestamp": [int(datetime.fromisoformat(d + "T15:00:00+00:00").timestamp()) for d in ds], "indicators": {"adjclose": [{"adjclose": out}]}}]}}).encode()
        if "blackrock" in url:
            raise OSError("closed")
        if "imf.org" in url:
            return ("<x>" + "".join('<Series COUNTRY="%s">%s</Series>' % (c, "".join('<Obs TIME_PERIOD="%s-M%s" OBS_VALUE="%s"/>' % (m[:4], m[5:], 9 + i % 5) for i, m in enumerate(C.months_between("2005-01", "2026-06")))) for c in E.FM_LOCAL[:12]) + "</x>").encode()
        raise OSError("no such page")
    return f


@test
def the_engine_writes_the_page_the_history_and_the_library():
    s3, asked, was = S3(fake_world()), [], (F.client, F.http, F.time.sleep)
    F.client, F.http, F.time.sleep = (lambda: s3), fake_http(asked), (lambda s: None)
    try:
        r = F.run({}, datetime(2026, 12, 23, 2, 0, tzinfo=timezone.utc), log=lambda *a: None)
    finally:
        F.client, F.http, F.time.sleep = was
    assert r["ok"] and r["as_of"] == "2026-12-22" and r["bonds_as_of"] == "2026-12-18"
    doc, hist, lib = s3.put[F.DOC], s3.put[F.HIST], s3.put[F.LIB]
    assert doc["head"] == ["EMFX", "EMUSD", "FMFX", "FMUSD"]
    q = doc["lines"]["EMFX"]
    assert q["from"] == "1994-12-31" and q["daily_from"] < "2008-03" and q["n"] == 20 and set(q["moves"]) == set(C.WINDOWS)
    assert q["sides"]["1Y"]["up"] + q["sides"]["1Y"]["down"] + q["sides"]["1Y"]["flat"] == 20
    assert doc["lines"]["EMUSD"]["from"] < "1995-03" and doc["lines"]["FMUSD"]["from"] < "2010-03"
    assert abs(doc["lines"]["FMSPR"]["v"] - 5.6) < 0.4 and doc["lines"]["FMSPR"]["v"] > doc["lines"]["EMSPR"]["v"]
    assert all(m["peg"] is None for m in doc["members"]["fx_em"] if m["in"]) and any(m["ccy"] == "SAR" and not m["in"] for m in doc["members"]["fx_em"])
    assert {x["ccy"] for x in doc["members"]["fx_fm"]} >= {"VND", "PKR", "KZT", "XOF"}
    for k in ("EMFX", "FMFX", "EMUSD", "FMUSD", "EMSPR", "FMSPR"):
        assert set(doc["tests"][k]) == {"drop", "trend", "year"}
    assert "holdings EMB" in doc["notes"] and "embi" in doc["notes"]                  # what could not be read is said
    ids = [s["id"] for s in lib["series"]]
    assert set(ids) == set(E.LINES) - {"EMBI"} and all(len(s["obs"]) > 12 and s["obs"] == sorted(s["obs"]) for s in lib["series"])
    assert set(hist["s"]) == set(ids) | {"SPX"} and len(hist["s"]["EMFX"]["p"]) < 3000
    assert len(doc["read"]) == 3
    assert not any("em-baskets-bank" in k for k in (F.DOC, F.HIST, F.LIB))


@test
def the_page_stays_when_a_basket_cannot_be_built():
    w = fake_world()
    w[F.BANK + "h/EMB.json.gz"] = {d: r[:4] for d, r in w[F.BANK + "h/EMB.json.gz"].items()}
    s3, was = S3(w), (F.client, F.http, F.time.sleep)
    F.client, F.http, F.time.sleep = (lambda: s3), fake_http([]), (lambda s: None)
    try:
        F.run({}, datetime(2026, 12, 23, 2, 0, tzinfo=timezone.utc), log=lambda *a: None)
        raise AssertionError("published without a frontier basket")
    except RuntimeError as ex:
        assert "FMUSD" in str(ex)
    finally:
        F.client, F.http, F.time.sleep = was
    assert F.DOC not in s3.put


if __name__ == "__main__":
    bad = 0
    for f in TESTS:
        try:
            f()
        except Exception as ex:  # noqa: BLE001
            import traceback
            bad += 1
            print("FAIL", f.__name__, repr(ex)[:300])
            traceback.print_exc()
    print("%d tests passed" % (len(TESTS) - bad) if not bad else "%d of %d tests failed" % (bad, len(TESTS)))
    sys.exit(1 if bad else 0)
