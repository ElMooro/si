"""python3 aws/lambdas/justhodl-money-fund-flows/tests/run_tests.py - no network, no AWS. The filings here are made up to test the
arithmetic; nothing of them is shown anywhere."""
import gzip
import io
import json
import os
import sys
import types
import zipfile
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.modules.setdefault("boto3", types.ModuleType("boto3"))
import lambda_function as L  # noqa: E402
import mf_build as B  # noqa: E402
import mf_read as R  # noqa: E402

BN = 10 ** 9


def tsv(rows):
    head = list(rows[0])
    return "\n".join(["\t".join(head)] + ["\t".join(str(r.get(h, "")) for h in head) for r in rows]) + "\n"


def zf(**tables):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        for n, rows in tables.items():
            z.writestr(n + ".tsv", tsv(rows))
    return zipfile.ZipFile(io.BytesIO(b.getvalue()))


def sub(a, day, form="N-MFP2", series="S1", filed="05-FEB-2019"):
    return {"ACCESSION_NUMBER": a, "REPORTDATE": day, "SUBMISSIONTYPE": form, "SERIESID": series, "FILING_DATE": filed}


def lvl(a, cat="Government", n=100, feeder=""):
    return {"ACCESSION_NUMBER": a, "MONEYMARKETFUNDCATEGORY": cat, "FEEDERFUNDFLAG": feeder, "NETASSETOFSERIES": n}


def test_every_form_is_read_the_same_way():
    old = R.filings(zf(NMFP_SUBMISSION=[sub("a", "31-JAN-2012", "N-MFP")], NMFP_SERIESLEVELINFO=[lvl("a", "Treasury", 500)], NMFP_CLASSLEVELINFO=[
        {"ACCESSION_NUMBER": "a", "TOTFORMNTHWLYGROSSSUBSCRIPTION": "70", "TOTFORMNTHWLYGROSSREDEMPTION": "20"}, {"ACCESSION_NUMBER": "a", "TOTFORMNTHWLYGROSSSUBSCRIPTION": "5", "TOTFORMNTHWLYGROSSREDEMPTION": ""}]))
    assert old[0]["t"] == [75, 20] and old[0]["k"] == "government" and old[0]["m"] == "2012-01" and "w" not in old[0]
    mid = R.filings(zf(NMFP_SUBMISSION=[sub("b", "31-JAN-2019")], NMFP_SERIESLEVELINFO=[lvl("b", "Prime")], NMFP_CLASSLEVELINFO=[
        {"ACCESSION_NUMBER": "b", "TOTFORMNTHWLYGROSSSUBSCRIPTION": "9", "TOTFORMNTHWLYGROSSREDEMPTION": "4", "GROSSSUBSCRIPTIONFRIDAYWEEK1": "3", "GROSSREDEMPTIONFRIDAYWEEK1": "1"}]))
    assert mid[0]["w"] == {"1": [3, 1]} and mid[0]["t"] == [9, 4]
    new = R.filings(zf(NMFP_SUBMISSION=[sub("c", "2026-11-30", "N-MFP3"), sub("d", "2026-11-30", "NT N-MFP3", "S2")], NMFP_SERIESLEVELINFO=[lvl("c", "Other Tax Exempt Fund"), lvl("d")],
                       NMFP_CLASSLEVELINFO=[{"ACCESSION_NUMBER": "c", "TOTALGROSSSUBSCRIPTIONS": "8", "TOTALGROSSREDEMPTIONS": "10"}],
                       NMFP_DLYSHAREHOLDERFLOWREPORT=[{"ACCESSION_NUMBER": "c", "DAILYSHAREHOLDERFLOWDATE": "03-NOV-2026", "DAILYGROSSSUBSCRIPTIONS": "8", "DAILYGROSSREDEMPTIONS": "10"}]))
    assert len(new) == 1 and new[0]["d"] == {"2026-11-03": [8, 10]} and new[0]["k"] == "tax_exempt"


def test_kinds_and_dates():
    assert [R.kind_of(x) for x in ("Treasury", "Government/Agency", "Exempt Government", "Exempt Government, Treasury", "Prime", "Single State Fund", "Other Tax Exempt", "", None)] == ["government"] * 4 + ["prime", "tax_exempt", "tax_exempt", None, None]
    assert R.fridays("2019-03") == ["2019-03-01", "2019-03-08", "2019-03-15", "2019-03-22", "2019-03-29"]
    assert R.d_iso("7-jan-2015") == "2015-01-07" and R.d_iso("2020-02-29") == "2020-02-29" and R.d_iso("soon") is None
    assert B.step("2026-12") == "2027-01" and B.step("2026-01", -13) == "2024-12" and B.last_day("2024-02") == "2024-02-29" and B.last_day("2026-12") == "2026-12-31"


def row(f, m, t, n, k="government", **kw):
    return {"f": f, "m": m, "at": m + "-05", "a": f + m, "v": 3, "k": k, "x": 0, "n": n * BN, "t": None if t is None else [t[0] * BN, t[1] * BN], **kw}


def test_an_amendment_replaces_its_filing():
    a, b = row("S1", "2020-01", (5, 1), 10), {**row("S1", "2020-01", (6, 1), 10), "at": "2020-03-01"}
    assert R.newest([b, a])["2020-01"] == [b]


def test_repairs_are_counted_and_feeders_left_out():
    rows = [row("S1", "2011-01", (5, 1), 100), row("S1", "2011-02", (9, 4), 105),                          # honest
            row("S2", "2011-01", (0, 0), 50, "prime"), row("S2", "2011-02", (0, 0), 57, "prime"),            # reports no flow: its assets speak
            row("S3", "2011-01", (1, 1), 3), row("S3", "2011-02", (1, 229), 3),                              # a typing error of 228 billion
            row("S4", "2011-01", (1, 1), 20), row("S4", "2011-03", (1, 1), 26),                              # February's filing is missing
            {**row("S5", "2011-02", (90, 0), 90), "x": 1}]
    m, note = B.months(R.newest(rows))
    f = m["2011-02"]
    assert abs(f["all"] - (5 + 7 + 0 + 3) * BN) < 1 and f["prime"] == 7 * BN and note["replaced"] == 1 and f["silent"] == 1
    assert abs(f["level"]["all"] - (105 + 57 + 3 + 23) * BN) < 1 and 0 < f["est"] < 1


def test_weeks_from_fridays_and_from_days():
    fri = [row("S%d" % i, "2019-03", (1, 0), 10, w={"1": [3 * BN, BN], "5": [0, BN]}) for i in range(3)]
    d0 = date(2026, 11, 2)                                                                                    # a Monday
    days = {(d0 + timedelta(days=i)).isoformat(): [2 * BN, BN] for i in range(26) if (d0 + timedelta(days=i)).weekday() < 5}
    w = B.weeks(R.newest(fri + [row("S9", "2026-11", (1, 0), 10, d=days)]))
    assert w[0] == {"d": "2019-03-01", "all": 6 * BN, "government": 6 * BN, "prime": None, "tax_exempt": None} and w[1]["d"] == "2019-03-29" and w[1]["all"] == -3 * BN
    assert [x["d"] for x in w[2:]] == ["2026-11-11", "2026-11-18", "2026-11-25"] and w[2]["all"] == 5 * BN      # whole Thursday to Wednesday weeks only


HEAD = [["12/23/2026"], ["DATE", "TOTAL - ALL MONEY MARKET FUNDS"] + [""] * 7 + ["INSTITUTIONAL MONEY MARKET FUNDS"] + [""] * 7 + ["RETAIL MONEY MARKET FUNDS"] + [""] * 7, [""],
        ["", "TOTAL", "", "TAX-EXEMPT", "", "GOVERNMENT", "", "PRIME", ""] + ["TOTAL", "", "TAX-EXEMPT", "", "GOVERNMENT", "", "PRIME", ""] * 2]


def week_cells(d, inst=60, ret=40):
    return [d, 1.0, inst + ret, 1.0, 10.0, 1.0, inst + ret - 30, 1.0, 20.0] + [1.0, inst, 1.0, 5.0, 1.0, inst - 15, 1.0, 10.0] + [1.0, ret, 1.0, 5.0, 1.0, ret - 15, 1.0, 10.0]


def raises(fn, *a):
    try:
        fn(*a)
    except ValueError:
        return True
    return False


def test_the_industrys_files():
    w = R.workbook_weeks(HEAD + [week_cells("12/16/2026 "), week_cells("12/23/2026 ", 61)])
    assert w[1] == {"d": "2026-12-23", "total": 101 * 10 ** 6, "government": 71 * 10 ** 6, "prime": 20 * 10 ** 6, "tax_exempt": 10 * 10 ** 6, "retail": 40 * 10 ** 6, "institutional": 61 * 10 ** 6}
    bad = week_cells("12/23/2026")
    bad[2] = 500.0
    assert raises(R.workbook_weeks, HEAD + [bad]) and raises(R.workbook_weeks, [["nothing"]])
    text = ("Trends in Mutual Fund Investing\nOctober 2026\nNet New Cash Flow of Mutual Funds*\nMillions of dollars\n \tOct 2026\tSep 2026\tJan\u2013Oct 2026\tJan\u2013Oct 2025\nTotal long-term\t-1\t-2\t-3\t-4\n"
            "Total money market\t10\t-20\t3\t1,500\n\nTaxable money market\n\n\t9\t-22\t-1\t1,400\n\nTax-exempt money market\n\n\t1\t2\t4\t100\nTotal\t5\t6\t7\t8\n")
    r = R.monthly_release(text)
    assert r["m"] == "2026-10" and r["all"] == {"month": 10 ** 7, "before": -2 * 10 ** 7, "ytd": 3 * 10 ** 6, "ytd_before": 15 * 10 ** 8} and r["tax_exempt"]["ytd_before"] == 10 ** 8
    assert raises(R.monthly_release, "Page Not Found")
    assert R.book_years([["Year", "Flow"], [1984, 35080, ""], ["2025", "672,003"], ["1Net", ""]], {"flow": 1}) == {"1984": {"flow": 35080 * 10 ** 6}, "2025": {"flow": 672003 * 10 ** 6}}


def test_the_release_lane_wins_over_the_workbook():
    x = R.ici_weeks({"money_market_history": [{"week_ending": "2026-12-23", "total": 8081.02, "government": 6678.58}]}, [{"d": "2026-12-16", "total": 5}, {"d": "2026-12-23", "total": 7, "prime": 3}])
    assert [w["d"] for w in x] == ["2026-12-16", "2026-12-23"] and x[1]["total"] == 8081020000000 and x[1]["prime"] == 3
    y = R.ici_weeks({"money_market_history": [{"week_ending": "2026-12-23", "total": 8081.02}]}, [{"d": "2026-12-23", "total": 8081018000000}])
    assert y[0]["total"] == 8081018000000                                                                   # the same number, less rounded


def world():
    """thirty years of a small made-up industry, to see the documents hold together"""
    import math
    d, day = [], date(1990, 1, 2)
    while day <= date(2026, 12, 29):
        if day.weekday() < 5:
            d.append(day.isoformat())
        day += timedelta(days=1)
    spx = {"d": d, "c": [round(350 * math.exp(.0003 * i + .1 * math.sin(i / 200)), 2) for i in range(len(d))]}
    ret, ins, m, i = [], [], "1974-01", 0
    while m <= "2026-11":
        ret.append([m + "-01", 100 + i + 5 * math.sin(i / 7)])
        if m <= "2021-01":
            ins.append([m + "-01", 80 + i])
        m, i = B.step(m), i + 1
    wk, wi, x, j = [], [], date(1980, 2, 4), 0
    while x <= date(2026, 11, 30):
        wk.append([x.isoformat(), 100 + j / 4])
        if x <= date(2021, 2, 1):
            wi.append([x.isoformat(), 80 + j / 4])
        x, j = x + timedelta(days=7), j + 1
    q = [["%d-%02d-01" % (y, a), 3000.0] for y in range(1970, 2027) for a in (1, 4, 7, 10) if (y, a) <= (2026, 7)]
    ser = {"RMFNS": ret, "IMFNS": ins, "WRMFNS": wk, "WIMFNS": wi, "MMMFFAQ027S": q, "BOGZ1FU634090005Q": q, "BOGZ1FU634090005A": [["%d-01-01" % y, 12000.0] for y in range(1970, 2026)]}
    rows, m, n = [], "2010-11", 1000
    while m <= "2026-11":
        n += 3
        extra = {"w": {"1": [BN, 0]}} if "2016-10" <= m <= "2024-05" else {}
        if m >= "2024-06":
            a = date(int(m[:4]), int(m[5:]), 1)
            extra = {"d": {(a + timedelta(days=k)).isoformat(): [BN, 0] for k in range(31) if (a + timedelta(days=k)).month == a.month and (a + timedelta(days=k)).weekday() < 5}}
        rows.append(row("S1", m, (5, 2), n, **extra))
        m = B.step(m)
    weeks = [{"d": (date(2026, 8, 12) + timedelta(days=7 * k)).isoformat(), "total": (1190 + k) * BN, "government": (900 + k) * BN, "prime": 200 * BN, "tax_exempt": 90 * BN, "retail": 500 * BN, "institutional": (690 + k) * BN} for k in range(20)]
    more = {"weeks": weeks, "release": {"m": "2026-10", "all": {"month": BN, "before": 0, "ytd": 2 * BN, "ytd_before": 5 * BN}}, "new": {"2025": {"flow": 30 * BN}}, "left": {"2025": {"paid": 9 * BN, "reinvested": 6 * BN}}}
    return R.newest(rows), ser, more, spx


def test_the_documents():
    by, ser, more, spx = world()
    doc, hist = L.documents(by, ser, None, more, spx, datetime(2026, 12, 30, tzinfo=timezone.utc), {}, {"files": 1, "read_now": 0})
    json.dumps(doc, allow_nan=False), json.dumps(hist, allow_nan=False)
    rows = {r["id"]: r for r in doc["board"]["rows"]}
    assert [r["id"] for r in doc["board"]["rows"]] == ["spx", "all", "government", "prime", "tax_exempt", "retail", "institutional"]
    assert doc["board"]["week"] == "2026-12-23" and doc["board"]["month"] == "2026-11" and rows["all"]["w1"] == 1 and rows["all"]["w4"] == 4 and rows["all"]["w13"] == 13
    assert rows["all"]["m1"] == 3 and rows["all"]["m12"] == 36 and rows["institutional"]["m1"] is None and rows["institutional"]["year"] is None and rows["retail"]["fed"]
    m = {r[0]: r for r in hist["m"]}
    assert m["2010-11"][14] == "assets" and m["2010-12"][14] == "flow" and m["1996-01"][1] is not None and m["2021-03"][6] is None        # a gap stays a gap
    w = {r[0]: r for r in hist["w"]}
    assert hist["w"][0][0] == "1980-02-11" and w["2016-10-07"][8] == "flow" and w["2026-12-23"][8] == "assets" and all(len(r) == len(hist["cols"]["w"]) for r in hist["w"]) and all(len(r) == len(hist["cols"]["m"]) for r in hist["m"])
    assert [r[0] for r in hist["w"]] == sorted({r[0] for r in hist["w"]})
    y = {r[0]: r for r in doc["yearly"]}
    assert y["2025"][1] == 36 and y["2025"][3] == 30 and y["2025"][4] == 6 and y["2026"][3] == 2 and y["2026"][6] == 10 and y["2026"][5] == 11 and y["2000"][3] is None
    assert doc["new_money"] == {"m": "2026-10", "all": {"month": 1.0, "before": 0.0, "ytd": 2.0, "ytd_before": 5.0}}                 # billions, like everything else
    assert hist["q"][-1] == ["2026-Q4", 6, 6, 0, 0, hist["m"][-1][7], "flow", False]
    assert doc["test"]["holds"] in (True, False) and len(doc["test"]["spans"]) == 2 and all(len(o["periods"]) == 2 for o in doc["test"]["spans"])
    assert all(x["after"] is None or x["m"] <= "2025-12" for x in doc["spikes"]["in"] + doc["spikes"]["out"])


def test_a_pattern_that_flips_does_not_count():
    """before 2011 much money in comes before weak stocks, after it before strong ones: that is not a rule"""
    m, rows, level, px, c = "1995-01", [], 1000.0, {"d": [], "c": []}, 100.0
    k = 0
    while m <= "2026-11":
        big = (k // 12) % 2 == 0
        f = 30.0 + k * 7 % 11 if big else -5.0 - k * 7 % 11
        rows.append([m, f] + [None] * 5 + [level] + [None] * 6 + ["flow"])
        up = (big != (m < "2011-01"))
        c *= 1.02 if ((k - 13) // 12 % 2 == 0) == up or up else .99
        px["d"].append(B.last_day(m))
        px["c"].append(c)
        m, k = B.step(m), k + 1
    t = B.test(rows, px)
    assert t["holds"] is False and all(len(o["periods"]) == 2 for o in t["spans"])


def test_a_file_is_read_once():
    store = {}

    class S3:
        def get_object(self, Bucket, Key):
            if Key not in store:
                raise KeyError(Key)
            return {"Body": io.BytesIO(store[Key])}

        def put_object(self, Bucket, Key, Body, **kw):
            store[Key] = Body
    z = io.BytesIO()
    with zipfile.ZipFile(z, "w") as f:
        f.writestr("NMFP_SUBMISSION.tsv", tsv([sub("a", "31-JAN-2019")]))
        f.writestr("NMFP_SERIESLEVELINFO.tsv", tsv([lvl("a")]))
        f.writestr("NMFP_CLASSLEVELINFO.tsv", tsv([{"ACCESSION_NUMBER": "a", "TOTFORMNTHWLYGROSSSUBSCRIPTION": "9", "TOTFORMNTHWLYGROSSREDEMPTION": "4"}]))
    store["raw/1.zip"] = z.getvalue()
    man = {"sets": {"nmfp": {"files": {"1.zip": {"key": "raw/1.zip", "sha256": "x", "period": "2019-01"}, "2.zip": {"key": "raw/2.zip", "sha256": "y", "period": "2019-02"}, "1.zip#old": {}}}}}
    store[L.FILES] = json.dumps(man).encode()
    notes = {}
    got, src = L.filings(S3(), notes)
    assert src["read_now"] == 1 and got["2019-01"][0]["t"] == [9, 4] and "filings 2.zip" in notes
    assert L.filings(S3(), {})[1]["read_now"] == 0
    man["sets"]["nmfp"]["files"]["1.zip"]["sha256"] = "z"
    store[L.FILES] = json.dumps(man).encode()
    assert L.filings(S3(), {})[1]["read_now"] == 1 and gzip.decompress(store[L.BANK + "filings.json.gz"])
    n2 = {}
    L.filings(S3(), n2, lambda: 1.0)
    assert "still to read" in n2["filings"]


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for name, fn in tests:
        fn()
        print("ok", name)
    print("%d tests passed" % len(tests))
