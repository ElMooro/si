"""Tests of the world yield curves.  Made-up numbers only; no network, no bucket."""
import gzip
import io
import json
import math
import os
import sys
import zipfile
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lambda_function as F  # noqa: E402
import wc_build as B  # noqa: E402
import wc_catalog as K  # noqa: E402
import wc_core as C  # noqa: E402
import wc_read as R  # noqa: E402

TESTS = []
TODAY = "2026-12-23"


def test(f):
    TESTS.append(f)
    return f


def near(a, b, eps=1e-6):
    assert a is not None and abs(a - b) <= eps, (a, b)


def days(a, b, f, kind="D"):
    d, out = date.fromisoformat(a), []
    while d.isoformat() <= b:
        if d.weekday() < 5:
            out.append([d.isoformat(), round(f(d), 4), kind])
        d += timedelta(days=1)
    return out


def months(a, b, f, kind="M"):
    y, m, out = int(a[:4]), int(a[5:7]), []
    while "%04d-%02d" % (y, m) <= b:
        k = "%04d-%02d" % (y, m)
        out.append([C.mid(k) if kind == "M" else C.month_end(k), round(f(date(y, m, 15)), 4), kind])
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


# ------------------------------------------------------------------------------------------------ the arithmetic
@test
def rows_are_clean_and_dated_by_kind():
    q = C.rows([("2020-01", 1.0), ("2020-02", None), ("2020-03", float("nan")), ("2020-04", 1e6)], "M")
    assert q == [["2020-01-15", 1.0, "M"]]
    assert C.rows([("2020-02", 2)], "E") == [["2020-02-29", 2.0, "E"]]


@test
def whole_curves_join_every_maturity_and_keep_gaps_open():
    src = {"par:%s" % t: days("2020-01-01", "2026-12-22", lambda d, k=k: 3 + k / 10.0) for k, t in enumerate(["3M", "2Y", "10Y"])}
    src["fred:DGS10"] = days("2015-01-01", "2020-06-30", lambda d: 3.2)
    src["buba:D10"] = days("2020-01-01", "2026-12-22", lambda d: 2.0)
    w = B.whole_curves(src, TODAY)
    assert list(w) == ["US"], list(w)                                 # one maturity is no curve
    u = w["US"]
    assert u["m"] == ["3M", "2Y", "10Y"] and u["from"] == "2015-01-01" and len(u["gap"]) == len(u["v"]["10Y"]) == len(u["v"]["3M"])
    assert u["v"]["3M"][0] is None and u["v"]["10Y"][0] == 3.2 and u["v"]["10Y"][-1] == 3.2 and u["v"]["2Y"][-1] == 3.1
    assert u["d0"] + sum(u["gap"]) == date(2026, 12, 22).toordinal() - date(1970, 1, 1).toordinal()


@test
def japans_ministry_is_read_with_every_maturity():
    old = b"Interest Rate,,,(Unit : %)\r\nDate,1Y,2Y,10Y\r\n1974/9/24,10.327,9.362,-\r\n2026/11/30,0.9,1.1,1.9\r\n"
    now = b"Interest Rate (December, 2026),,,(Unit : %)\r\nDate,1Y,2Y,10Y\r\n2026/12/1,0.95,1.15,1.95\r\n"
    q = R.mof(old, now)
    assert q["1"][0] == ["1974-09-24", 10.327, "D"] and q["10"] == [["2026-11-30", 1.9, "D"], ["2026-12-01", 1.95, "D"]]


@test
def a_running_month_has_no_average_and_few_days_make_none():
    rs = days("2026-10-01", "2026-12-22", lambda d: 2.0)
    m = C.monthly(rs, "M", TODAY)
    assert sorted(m) == ["2026-10", "2026-11"]
    assert C.monthly(rs[:5], "M", TODAY) == {}
    assert C.monthly(rs, "E", TODAY)["2026-10"] == 2.0


@test
def publishers_join_only_where_they_agree():
    new, old = days("2000-01-03", "2020-12-31", lambda d: 5.0), months("1990-01", "2005-12", lambda d: 5.1)
    rs, used, no = C.join([("a:1", new), ("b:1", old)], TODAY)
    assert rs[0][0] == "1990-01-15" and [u["src"] for u in used] == ["b:1", "a:1"] and not no
    near(used[0]["check"]["abs"], 0.1)
    rs, used, no = C.join([("a:1", new), ("b:1", months("1990-01", "2005-12", lambda d: 5.6))], TODAY)
    assert rs[0][0] == "2000-01-03" and no[0]["side"] == "before" and len(used) == 1
    rs, _u, no = C.join([("a:1", days("2000-01-03", "2020-12-31", lambda d: 14.0)), ("b:1", months("1990-01", "2005-12", lambda d: 14.5))], TODAY)
    assert rs[0][0] == "1990-01-15" and not no                    # half a point at 14% is the same share as 0.21 at 6%


@test
def days_of_the_first_source_are_never_replaced():
    a, b = days("2010-01-04", "2010-12-31", lambda d: 3.0), days("2009-01-01", "2011-12-30", lambda d: 3.1)
    rs, _u, _n = C.join([("a:1", a), ("b:1", b)], TODAY)
    got = {x[0]: x[1] for x in rs}
    assert got["2010-06-01"] == 3.0 and got["2009-06-01"] == 3.1 and got["2011-06-01"] == 3.1 and len(got) == len(rs)


@test
def daily_closes_take_over_a_monthly_line():
    rs = months("2000-01", "2026-11", lambda d: 4.0)
    tv = days("2026-09-03", "2026-12-23", lambda d: 4.1)
    out, row, no = C.tail(rs, "tv:x", tv, TODAY)
    assert no is None and row["from"] == "2026-09-03" and out[-1] == ["2026-12-23", 4.1, "D"]
    assert [x[0] for x in out if x[2] == "M"][-1] == "2026-08-15"
    out, row, no = C.tail(rs, "tv:x", days("2026-09-03", "2026-12-23", lambda d: 5.0), TODAY)
    assert row is None and no["side"] == "after" and out == rs
    out, row, no = C.tail(rs, "tv:x", days("2026-12-17", "2026-12-23", lambda d: 4.2), TODAY)
    assert row and out[-6][2] == "M" and out[-6][0] == "2026-11-15"
    out, row, no = C.tail(months("1990-01", "2015-02", lambda d: 1.5), "tv:x", tv, TODAY)
    assert row is None and no["check"]["days"] > 4000              # eleven years later is not the same line


@test
def misprints_go_and_crises_stay():
    rs = days("2003-12-01", "2004-01-15", lambda d: 4.3)
    for x in rs:
        if x[0] in ("2003-12-22", "2003-12-23"):
            x[1] = 0.6
    ok, bad = C.misprints(rs)
    assert [x[0] for x in bad] == ["2003-12-22", "2003-12-23"] and len(ok) == len(rs) - 2
    rs = months("2011-01", "2012-12", lambda d: 12.0 if d.month != 7 else 17.9)
    assert C.misprints(rs)[1] == []                                # Portugal, July 2011
    rs = months("2025-01", "2025-12", lambda d: 13.4 if d.month != 8 else 56.2)
    assert [x[0] for x in C.misprints(rs)[1]] == ["2025-08-15"]
    step = days("2009-12-01", "2009-12-31", lambda d: 0.4 if d.day < 11 else 1.8)
    assert C.misprints(step)[1] == []                              # a new benchmark bond stays where it went


@test
def a_weekly_year_is_called_weekly():
    rs = [x for x in days("1995-01-02", "1995-12-29", lambda d: 5.0) if date.fromisoformat(x[0]).weekday() == 0] + days("1996-01-02", "1996-12-30", lambda d: 5.0)
    q = C.pace(rs)
    assert {x[2] for x in q if x[0] < "1996"} == {"W"} and {x[2] for x in q if x[0] > "1996"} == {"D"}


@test
def a_line_only_mixes_numbers_of_one_kind():
    a = months("2019-01", "2019-12", lambda d: 5.0) + days("2020-01-01", "2020-03-31", lambda d: 5.0)
    b = months("2019-01", "2020-03", lambda d: 3.0)
    q = C.combine([a, b], (1, -1), TODAY)
    assert {x[2] for x in q} == {"M"} and len(q) == 15 and all(x[1] == 2.0 for x in q)
    q = C.combine([months("2019-01", "2019-06", lambda d: 5.0, "E"), months("2019-01", "2019-06", lambda d: 3.0)], (1, -1), TODAY)
    assert q == []                                                 # a month-end and an average never meet
    q = C.combine([days("2020-01-01", "2020-01-31", lambda d: 5.0), [x for x in days("2020-01-01", "2020-01-31", lambda d: 1.0) if x[0] != "2020-01-15"]], (1, -1), TODAY)
    assert "2020-01-15" not in [x[0] for x in q] and q[0][2] == "D"      # a missing day is left out


@test
def moves_come_from_the_lines_own_last_day():
    rs = days("2020-01-01", "2026-12-22", lambda d: (d - date(2020, 1, 1)).days / 1000)
    m = C.moves(rs)
    near(m["1Y"], 0.365)
    near(m["1W"], 0.007)
    near(m["1D"], 0.001)
    assert C.moves(months("2020-01", "2026-11", lambda d: 1.0))["1W"] is None


@test
def the_forward_rate_and_the_bill():
    near(C.forward_3m(4.0, 1.5, 4.0, 1.75), 4.0)
    f = B.forward_line([["2020-01-02", 4.0, "D"]], [["2020-01-02", 5.0, "D"]], [["2020-01-02", 4.0, "D"]])
    assert 2.1 < f[0][1] < 2.4                                     # a curve rising a point a year prices rates well above today's
    near(R.bill_as_bond([["2000-01-03", 5.0, "D"]])[0][1], 5.1345, 1e-3)


@test
def the_share_upside_down_counts_countries():
    cs = {"C%02d" % i: months("1990-01", "2026-11", lambda d, i=i: -1.0 if i < 3 else 1.0) for i in range(12)}
    down, mid, n = B.share_down(cs, TODAY)
    assert down[-1][1] == 25.0 and mid[-1][1] == 1.0 and n["2026-11"] == 12
    cs["C05"] = cs["C05"][:-1]                                     # one country's month is not out yet: its last one counts
    assert B.share_down(cs, TODAY)[2]["2026-11"] == 12
    assert B.share_down({k: v for k, v in list(cs.items())[:9]}, TODAY)[0] == []


@test
def inversions_find_their_recession():
    rs = months("1998-01", "2004-12", lambda d: -0.5 if "2000-07" <= d.isoformat()[:7] <= "2001-02" else 1.0)
    spx = [[C.month_end("%04d-%02d" % (y, m)), 1500 - (100 if (y, m) >= (2001, 7) else 0)] for y in range(1998, 2005) for m in range(1, 13)]
    e = B.episodes(rs, ["1990-08", "2001-04"], spx, TODAY)
    assert len(e) == 1 and e[0]["start"] == "2000-07" and e[0]["recession"] == "2001-04" and e[0]["lead"] == 9
    near(e[0]["spx12"], -6.7, 0.05)
    assert B.episodes(rs, ["2007-12"], spx, TODAY)[0]["recession"] is None      # 89 months later is not a warning


@test
def the_currency_follows_or_it_does_not():
    gap = months("2000-01", "2026-11", lambda d: math.sin(d.toordinal() / 200))
    px = [[C.month_end(x[0][:7]), 100 + 5 * x[1]] for x in gap]
    assert B.follow(gap, px, TODAY) > 0.95 and B.follow(gap[:20], px, TODAY) is None
    pair, q = B.fx_line({"USD": [], "JPY": [["2020-01-02", 0.01]]}, "US", "JP")
    assert pair == "USD/JPY" and q == [["2020-01-02", 100.0]]
    pair, q = B.fx_line({"AUD": [["2020-01-02", 0.7]], "JPY": [["2020-01-02", 0.01]]}, "AU", "JP")
    near(q[0][1], 70.0)
    assert B.fx_line({}, "DE", "EA") == (None, [])


@test
def what_a_carry_trade_paid():
    gap = months("2000-01", "2026-11", lambda d: 5.0)
    px = [[C.month_end(x[0][:7]), 100.0 if x[0] < "2008-09" else 80.0] for x in gap]
    p = B.paid(gap, px, TODAY)
    assert p["now"] == 5.0 and p["worst"] == [-16.0, "2008-09"] and p["best"][0] == 5.0 and p["from"] == "2001-01"
    near(p["won"], 96, 1)
    assert B.paid(gap[:30], px, TODAY) is None
    pair, q = B.fx_line({"TRY": [["2000-04-28", 1.0], ["2000-04-30", 2.0]], "JPY": [["2000-04-28", 0.01], ["2000-05-20", 0.01]]}, "TR", "JP")
    assert pair == "TRY/JPY" and q == [["2000-04-28", 100.0], ["2000-04-30", 200.0]], "a weekend month-end takes the Friday"
    s = B.stocks_row([[x[0], 100.0 + i] for i, x in enumerate(days("2024-01-01", "2026-12-22", lambda d: 0))])
    assert s["date"] == "2026-12-22" and s["moves"]["1Y"] > 0 and s["moves"]["1D"] > 0


# ------------------------------------------------------------------------------------------------ the lists
@test
def every_line_has_its_yields_and_every_yield_a_known_publisher():
    ls = K.lines()
    assert len({x["id"] for x in ls}) == len(ls) >= 155
    for x in ls:
        assert x["g"] in dict(K.GROUPS) and len(x["n"]) < 120 and all(y in K.Y for y in list(x["legs"]) + list(x.get("swap") or [])), x["id"]
        for c in x.get("fx") or []:
            assert K.CCY[c] == "USD" or K.CCY[c] in K.FX, x["id"]
        for c in (x.get("cc"), x.get("a"), x.get("b")):
            assert c is None or c in K.NAMES
    for y, q in K.Y.items():
        assert q and all(n.split(":")[0] in K.PUBLISHER for n in q), y
        tv = [n.startswith("tv:") for n in q]
        assert tv == sorted(tv), y                                 # a day's close never comes before the official number
    assert set(K.LEAD) <= {x["id"] for x in ls} and set(F.MUST) <= {x["id"] for x in ls}


@test
def the_ask_is_covered():
    ids = {x["id"] for x in K.lines()}
    assert {"US2S10S", "US3M10Y", "USNTFS", "BTPBUND", "OATBUND", "BONOBUND", "GILTBUND", "ITFR10", "ESFR10", "ITES10", "CUSJP10", "CUSJP2", "CAUJP10", "CNZJP10", "NUSJP", "NMXJP", "NBRUS", "NTRUS", "NUSCH"} <= ids


# ------------------------------------------------------------------------------------------------ the readers
def book(sheets):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("xl/workbook.xml", '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>%s</sheets></workbook>'
                   % "".join('<sheet name="%s" sheetId="%d" r:id="r%d"/>' % (n, i, i) for i, n in enumerate(sheets)))
        z.writestr("xl/_rels/workbook.xml.rels", "<Relationships>%s</Relationships>" % "".join('<Relationship Id="r%d" Target="worksheets/s%d.xml"/>' % (i, i) for i in range(len(sheets))))
        z.writestr("xl/sharedStrings.xml", '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><si><t>years:</t></si></sst>')
        for i, rs in enumerate(sheets.values()):
            z.writestr("xl/worksheets/s%d.xml" % i, '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>%s</sheetData></worksheet>' % "".join(
                "<row>%s</row>" % "".join('<c r="%s%d"%s><v>%s</v></c>' % (c, j + 1, ' t="s"' if v == "S0" else "", "0" if v == "S0" else v) for c, v in r.items()) for j, r in enumerate(rs)))
    return b.getvalue()


@test
def the_bank_of_england_workbooks():
    raw = book({"3. spot, short end": [{"A": "S0", "B": "0.24999999"}, {"A": "46357", "B": "4.2"}], "4. spot curve": [{"A": "S0", "B": "0.5", "C": "2", "D": "10"}, {"A": "46357", "B": "4.3", "C": "4.40001", "D": "5"}]})
    z = io.BytesIO()
    with zipfile.ZipFile(z, "w") as q:
        q.writestr("GLC Nominal daily data_2025 to present.xlsx", raw)
        q.writestr("GLC Nominal daily data_2016 to 2024.xlsx", book({"4. spot curve": [{"A": "S0", "B": "2"}, {"A": "44000", "B": "1"}]}))
        q.writestr("OIS daily data current month.xlsx", raw)
        q.writestr("GLC Real daily data current month.xlsx", b"not read")
    assert R.boe_zip(z.getvalue())["2026-12-01"] == {"2": 4.4, "10": 5.0} and len(R.boe_zip(z.getvalue())) == 2 and len(R.boe_zip(z.getvalue(), True)) == 1
    assert R.boe_ois(z.getvalue()) == {"2026-12-01": 4.2}


@test
def the_other_files():
    q = R.bde('"C","D_1NBBO309"\n"FRECUENCIA","MENSUAL"\n"ENE 1996","10.42"\n"FEB 1996","_"\n'.encode("latin-1"))
    assert q["D_1NBBO309"] == [["1996-01-15", 10.42, "M"]]
    assert R.bde(b'"C","X"\n"FRECUENCIA","DIARIA"\n"02 ENE 1996","9.5"\n')["X"] == [["1996-01-02", 9.5, "D"]]
    assert R.bundesbank("x\n1997-08-07;5,61;\n1997-08-08;.;\n", "D") == [["1997-08-07", 5.61, "D"]]
    assert R.oecd("REF_AREA,FREQ,MEASURE,TIME_PERIOD,OBS_VALUE\nITA,M,IRLT,1996-01,10.4\nITA,A,IRLT,1996,9\n") == {("ITA", "IRLT"): [["1996-01-15", 10.4, "M"]]}
    assert R.snb('"Date";"D0";"D1";"Value"\n"1996-01-08";"CHF";"10J";"3.7"\n"1996-01-08";"CHF";"5J";"3"\n') == {"10": [["1996-01-08", 3.7, "D"]], "5": [["1996-01-08", 3.0, "D"]]}
    assert R.boc('"x"\n"date","BD.CDN.10YR.DQ.YLD","BD.CDN.LONG.DQ.YLD"\n"2001-01-02","5.3","5.5"\n') == {"10": [["2001-01-02", 5.3, "D"]], "30": [["2001-01-02", 5.5, "D"]]}
    assert R.hkma([{"end_of_day": "1996-10-31", "efn_10y": 7.1, "efb_91d": 5.0, "efn_15y": None}, {"end_of_day": "2018-11-09", "closing_ref_rate_10y**": 2.457}]) == {"10y": [["1996-10-31", 7.1, "D"]], "91d": [["1996-10-31", 5.0, "D"]], "g10y": [["2018-11-09", 2.457, "D"]]}
    assert R.imf('<Series A="1" COUNTRY="KOR" ><Obs TIME_PERIOD="1996-M01" OBS_VALUE="10.0" D="O"/></Series><Series COUNTRY="AGO" ></Series>', {"KOR"}) == {"KOR": [["1996-01-15", 10.0, "M"]]}
    assert F.bands([["2001-03-01", 0.0], ["2001-04-01", 1.0], ["2001-05-01", 1.0], ["2001-06-01", 0.0], ["2020-03-01", 1.0]]) == [["2001-04", "2001-05"], ["2020-03", "2020-03"]]


# ------------------------------------------------------------------------------------------------ the whole build, from made-up yields
def world(skip=()):
    src = {}
    for y, q in K.Y.items():
        base = 1.0 + (sum(map(ord, y)) % 40) / 10
        up = 0.2 if y.endswith(("I3", "ON", "3M")) else 1.5 if "10" in y else 0.9
        n = next(x for x in q if not x.startswith("tv:"))
        if n in skip:
            continue
        kind = "E" if n.split(":")[0] == "sg" or n.startswith("buba:M") else "M" if n.split(":")[0] in ("bde", "oecd", "imf", "twcb") or "FM.M" in n else "D"
        f = lambda d, b=base, u=up: b + u + 0.8 * math.sin(d.toordinal() / 900)
        src[n] = days("1994-01-03", "2026-12-22", f) if kind == "D" else months("1994-01", "2026-11", f, kind)
        for t in q:
            if t.startswith("tv:"):
                src[t] = days("2026-09-03", "2026-12-22", f)
    fx = {c: [[C.month_end("%04d-%02d" % (a, m)), 1 + a / 5000 + m / 100] for a in range(1994, 2027) for m in range(1, 13) if (a, m) < (2026, 12)] for c in K.FX}
    fx["USD"] = []
    return src, fx


@test
def the_build_draws_every_line_and_marks_what_it_is_made_of():
    src, fx = world()
    spx = [[x[0], 1000.0] for x in months("1960-01", "2026-11", lambda d: 0)]
    doc, hist, spark, lib = B.build(src, fx, spx, ["2001-04", "2008-01"], TODAY + "T22:00:00+00:00")
    assert len(doc["lines"]) == len(K.lines()) == len(hist) == len(spark["s"]) == len(lib["series"]) - sum(len(q["rows"]) for q in doc["yields"]), doc["build_notes"]
    x = {q["id"]: q for q in doc["lines"]}
    assert all(q["from"] <= "1996-12-31" for q in doc["lines"]) and doc["late"] == []
    assert x["BTPBUND"]["fx" if False else "legs"][0][0] == "IT10Y" and x["CUSJP10"]["fx"]["pair"] == "USD/JPY" and "fx" not in x["BTPBUND"]
    h = hist["BTPBUND"]
    assert h["joins"] and h["spans"][-1][2] == "D" and [p[0] for p in h["p"]] == sorted({p[0] for p in h["p"]})
    assert x["WINV"]["unit"] == "%" and "countries" in x["WINV"]["state"] and set(doc["tests"]) == {"US3M10Y", "US2S10S", "USNTFS"}
    y = {q["a"] + q["b"]: q for q in doc["carry"]}
    assert set(y["USJP"]["gaps"]) == {"on", "y2", "y10"} and y["USJP"]["n"] == "US dollar against Japanese yen" and y["USJP"]["paid"]["n"] > 300 and "USEA" in y
    assert len(doc["read"]) == 4 and all("—" not in s and "nan" not in s.lower() for s in doc["read"])
    json.dumps([doc, hist, spark, lib], allow_nan=False)


@test
def icelands_xml_is_read_month_first():
    e = lambda d, v: "<Entry><Date>%s 12:00:00 AM</Date><Value>%s</Value></Entry>" % (d, v)
    raw = '<Group><TimeSeries ID="30145"><Name>x</Name><TimeSeriesData>%s</TimeSeriesData></TimeSeries><TimeSeries ID="1"><TimeSeriesData>%s</TimeSeriesData></TimeSeries></Group>' % (e("1/2/2020", "3.216600") + e("12/22/2026", "7.414800"), e("1/2/2020", "9"))
    assert R.sedlabanki(raw.encode(), {"2": "30145", "10": "30167"}) == {"2": [["2020-01-02", 3.2166, "D"], ["2026-12-22", 7.4148, "D"]]}
    rows, lib = B.iceland({"isl:2": days("2025-01-02", "2026-12-22", lambda d: 7.0 if d.year == 2026 else 8.0)})
    assert rows[0]["id"] == lib[0]["id"] == "IS02Y" and rows[0]["ago"][1] == 8.0 and len(rows) == 1


@test
def taiwan_joins_its_auctions_to_the_daily_closes():
    close = lambda v: days("2026-12-17", "2026-12-25", lambda d: v)
    src = {"tv:tw-2y": close(1.46), "tv:tw-10y": close(1.92), "tv:tw-20y": close(2.1), "tv:tw-30y": close(2.33),
           "twa:2": [["2005-01-07", 1.322], ["2026-01-22", 1.206], ["2026-10-19", 1.622]], "twa:20": [["2010-01-28", 2.2], ["2026-03-03", 1.5]], "twa:30": [["2026-11-04", 4.9]], "twa:5": [["2026-09-04", 1.779]]}
    ten = [["1994-12-15", 7.24, "M"], ["2026-10-15", 2.01, "M"]] + close(1.92)
    rows, lib = B.taiwan(src, ten, "2026-12-28")
    q = {x["t"]: x for x in rows}
    assert [x["t"] for x in rows] == [2, 5, 10, 20, 30] and [x["id"] for x in lib] == ["TW02Y", "TW05Y", "TW10Y", "TW20Y", "TW30Y"]
    assert q[2]["from"] == "2005-01-07" and q[2]["old"] == 3 and q[2]["daily_from"] == "2026-12-17" and q[2]["ago"] == ["2026-01-22", 1.206]
    assert q[10]["from"] == "1994-12-15" and q[10]["kind"] == "avg" and q[10]["ago"] is None
    assert q[20]["old"] == q[30]["old"] == 0                       # an auction long ago, or far from the closes, is not joined to them
    assert q[5]["v"] == 1.779 and q[5]["daily_from"] is None and lib[1]["obs"] == [["2026-09-04", 1.779]]
    assert lib[0]["obs"][:3] == src["twa:2"] and "Treasury auctions since 2005, then daily closes" in lib[0]["name"]


@test
def a_line_without_a_yield_is_left_out_and_said():
    src, fx = world(skip=("mof:30",))
    doc, hist, _s, _l = B.build(src, fx, [], [], TODAY + "T22:00:00+00:00")
    assert "JP10S30S" not in hist and any("JP10S30S" in n for n in doc["build_notes"]) and "JP2S10S" in hist


# ------------------------------------------------------------------------------------------------ the engine with a bucket in memory
class Bucket:
    def __init__(self):
        self.o = {}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.o[Key])}

    def head_object(self, Bucket, Key):
        return {"ETag": str(len(self.o[Key]))}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def doc(self, k):
        return json.loads(gzip.decompress(self.o[k]))


@test
def the_kept_copy_stands_in_for_a_silent_publisher():
    b = Bucket()
    now = datetime(2026, 12, 23, 23, tzinfo=timezone.utc)
    q = F.Inputs(b, now, print)
    assert q.kept("x", lambda: {"a": 1}) == {"a": 1}

    def broken():
        raise RuntimeError("HTTP 503")
    assert q.kept("x", broken) == {"a": 1} and "kept copy of 2026-12-23" in q.notes["x"]
    assert q.kept("y", broken) is None and "HTTP 503" in q.notes["y"]
    assert q.kept("x", broken, 30) == {"a": 1}
    assert all(k.startswith("world-curves-bank/v1/") for k in b.o)


@test
def a_run_without_the_main_curves_changes_nothing():
    b = Bucket()
    was = (F.client, F.http, F.fred_key)

    def silent(*a, **k):
        raise RuntimeError("HTTP 503")
    F.client, F.http, F.fred_key = (lambda: b), silent, (lambda: "k")
    try:
        F.run({}, datetime(2026, 12, 23, 23, tzinfo=timezone.utc), log=lambda *_: None)
        raise SystemExit("it published an empty page")
    except (RuntimeError, ValueError):
        pass
    finally:
        F.client, F.http, F.fred_key = was
    assert F.DOC not in b.o


if __name__ == "__main__":
    for f in TESTS:
        f()
    print("%d tests passed" % len(TESTS))
