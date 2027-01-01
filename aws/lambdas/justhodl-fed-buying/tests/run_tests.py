"""Tests of the Fed's Treasury buying engine.  Made-up numbers only; no network, no bucket."""
import gzip
import io
import json
import math
import os
import sys
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.append(os.path.join(HERE, "..", "..", "..", "shared"))
import fb_build as B  # noqa: E402
import fb_read as R  # noqa: E402
import fm_build as M  # noqa: E402
import fm_loans as L  # noqa: E402
import lambda_function as F  # noqa: E402

TESTS, TODAY = [], "2026-12-24"


def test(f):
    TESTS.append(f)
    return f


def near(a, b, eps=1e-6):
    assert a is not None and abs(a - b) <= eps, (a, b)


def answer(i, day, bn, kind="Outright Bill Purchase", rows=None, note="", side="P", status="Results"):
    rows = rows if rows is not None else [["B 03/18/27", bn]]
    return {"operationId": i, "auctionStatus": status, "operationType": kind, "operationDate": day, "settlementDate": day, "maturityRangeStart": "2027-01-21", "maturityRangeEnd": "2027-04-15",
            "operationDirection": side, "closeTime": "09:20", "totalParAmtSubmitted": str(bn * 1e10), "totalParAmtAccepted": str(bn * 1e9), "note": note,
            "details": [{"cusip": "C%d" % k, "securityDescription": s, "parAmountAccepted": str(a * 1e9)} for k, (s, a) in enumerate(rows)] + [{"cusip": "Z", "securityDescription": "B 02/04/27", "parAmountAccepted": "0"}, {"cusip": "X", "securityDescription": "T 4.250 11/15/34"}]}


HEAD = '"Operation Date","Operation Time (ET)","Settlement Date","Operation Type","Security Type and Maturity","Maturity Range","Maximum Operation Size","Period","Planned Operation Amount","Tentative Schedule","Results","Next Schedule Release"\n'
TXT = "The Desk plans to conduct approximately $12.4 billion in reinvestment purchases and an additional approximately $10 billion in reserve management purchases over the noted monthly period."


def line(d, size, sector="Bill<br>1 to 4 months"):
    return '"%s","09:00 -<br>09:20 AM ","1/6/2027","Bill Purchases ","%s","5/7/2027 - 1/7/2028","$ %s billion","12/14/2026-<br>1/14/2027","%s","<a class=""x"" href=""#c"">Schedule</a>","To be released",""\n' % (d, sector, size, TXT)


FILE = HEAD + line("12/15/2026", "4.200") + line("12/21/2026", "4.199") + line("1/5/2027", "2.800", "Bill<br>4 to 12 months") + line("1/7/2027", "4.199")


def page(rows):
    return "<table>" + "".join("<tr><td>%s</td><td>%s</td><td><a href='#'>Schedule</a></td><td></td><td></td></tr>" % r for r in rows) + "</table>"


@test
def only_treasury_operations_with_a_result_count():
    assert R.operation(answer("a", "2009-12-21", 1, "Outright Agency Debt Purchase")) is None
    assert R.operation(answer("b", TODAY, 1, status="Open")) is None
    o = R.operation(answer("c", "2019-10-16", 7.5, note="Reserve Managment Purchase"))
    assert o["k"] == "bill" and o["side"] == 1 and o["rmp"] == 1
    assert R.operation(answer("d", "2012-01-04", 8, "Outright Coupon Sale", side="S"))["side"] == -1


@test
def securities_are_read_from_the_new_york_feds_own_line():
    assert R.security({"cusip": "A", "securityDescription": "T 4.250 11/15/34"}, "2026-01-02") == ["A", "T", 4.25, "2034-11-15"]
    assert R.security({"securityDescription": "TF -9.999 01/31/28"}, "2026-01-02")[1:] == ["TF", -9.999, "2028-01-31"]
    assert R.security({"securityDescription": "nonsense"}, "2026-01-02") is None
    q = R.items(answer("a", "2026-12-21", 3, rows=[["B 03/18/27", 1], ["B 04/06/27", 2]]))
    assert [x[3] for x in q] == ["2027-04-06", "2027-03-18"]                       # largest first, nothing bought is left out
    assert B.name_of("B", None, "2027-03-18") == "Bill due Mar 18, 2027" and B.name_of("T", 6.625, "2027-02-15") == "Treasury 6.625% due Feb 15, 2027" and B.name_of("T", 4.0, "2030-02-15") == "Treasury 4% due Feb 15, 2030"


@test
def new_answers_go_over_the_kept_ones_and_maturities_must_add_up():
    bank = R.merge([], [answer("a", "2026-12-15", 4.2), answer("b", "2026-12-17", 2.8)])
    near(sum(bank[0]["m"].values()), 4.2e9, 1)
    now = R.merge(bank, [answer("b", "2026-12-17", 2.9), answer("c", "2026-12-21", 4.199)])
    assert [o["id"] for o in now] == ["a", "b", "c"] and now[1]["a"] == 2.9e9
    assert "m" not in R.merge([], [answer("q", "2026-12-15", 4.2, rows=[["B 03/18/27", 1.0]])])[0]    # the securities do not add to the total


@test
def the_desks_sentence_is_split_by_purpose():
    assert R.planned(TXT) == {"reinvest": 12.4, "reserve": 10.0}
    assert R.planned("The Desk plans to conduct approximately $14.0 billion in reinvestment purchases and no reserve management purchases over") == {"reinvest": 14.0, "reserve": 0.0}
    assert R.planned("The Desk plans to conduct small value operations of approximately $150 million over") == {"small": 0.15}
    assert R.planned("The Desk will not conduct any Treasury securities operations over") == {"none": True}
    assert R.planned("The Desk plans to purchase approximately $120.0 billion ($60.0 billion per day) in Treasury purchases.") == {"buy": 120.0}


@test
def the_schedule_file_reads_as_printed():
    q = R.schedule(FILE)
    assert len(q) == 4 and q[0]["d"] == "2026-12-15" and q[2]["max"] == 2.8e9 and q[2]["sector"] == "Bill 4 to 12 months" and q[2]["hi"] == "2028-01-07"
    assert (q[0]["from"], q[0]["to"]) == ("2026-12-14", "2027-01-14") and q[0]["t"] == "09:00 - 09:20 AM"
    assert R.schedule("<html>not a file</html>") == []


@test
def the_plan_marks_what_is_done_next_and_ahead_and_stops_at_its_last_line():
    ops = R.merge([], [answer("a", "2026-12-15", 4.2), answer("b", "2026-12-21", 4.199), answer("old", "2026-12-07", 3.5)])
    p = B.plan(R.schedule(FILE), R.periods(page([("12/14/2026 - 1/14/2027", TXT)])), ops, TODAY)
    assert [r["st"] for r in p["rows"]] == ["done", "done", "next", "ahead"]
    near(p["done"], 8.399); near(p["left"], 6.999); near(p["total"], 22.4)
    assert p["next"]["d"] == "2027-01-05" and p["last"] == "2027-01-07" and p["release"]["d"] == "2027-01-14" and not p["over"]
    late = B.plan(R.schedule(FILE), [], ops, "2027-01-20")
    assert late["over"] and late["next"] is None and late["left"] == 0 and late["rows"][3]["st"] == "no result" and late["release"]["d"] == "2027-02-11"


@test
def the_ninth_business_day_rule_gives_every_period_of_2025_and_2026():
    starts = "2025-02-14 2025-03-14 2025-04-14 2025-05-14 2025-06-13 2025-07-15 2025-08-14 2025-09-15 2025-10-15 2025-11-17 2025-12-12 2026-01-15 2026-02-13 2026-03-13 2026-04-14 2026-05-14 2026-06-12 2026-07-14 2026-08-14 2026-09-15 2026-10-15 2026-11-16 2026-12-14"
    miss = []
    for s in starts.split():                                       # a period starts the business day after its schedule comes out
        y, m = int(s[:4]), int(s[5:7])
        if R.business_day(y, m, 10) != s:
            miss.append((s, R.business_day(y, m, 10)))
    assert not miss, miss
    assert R.next_release("2026-12-24") == "2027-01-14"


@test
def halves_of_a_month_are_joined_and_an_overtaken_plan_is_cut():
    half = "The Desk plans to purchase approximately $80 billion over the monthly period from 7/14/20 to 8/13/20. The Desk's current schedule covers purchases from %s."
    tab = R.periods(page([("7/28/2020 - 8/13/2020", half % "7/28/20 to 8/13/20"), ("7/14/2020 - 7/27/2020", half % "7/14/20 to 7/27/20"),
                          ("3/16/2020", "The Desk plans to purchase approximately $40.0 billion in Treasury purchases."),
                          ("3/13/2020 - 4/13/2020", "The Desk plans to purchase approximately $20.0 billion in reinvestment purchases and $60.0 billion in reserve management purchases over")]))
    ops = R.merge([], [answer("a", "2020-07-15", 40), answer("b", "2020-08-03", 40), answer("c", "2020-03-13", 37), answer("d", "2020-03-16", 40)])
    q = B.periods(tab, ops, TODAY)
    assert [(p["from"], p["to"]) for p in q] == [("2020-03-13", "2020-03-15"), ("2020-03-16", "2020-03-16"), ("2020-07-14", "2020-08-13")]
    assert q[0]["overtaken"] and q[0]["bought"] == 37 and q[2] == {"from": "2020-07-14", "to": "2020-08-13", "bought": 80.0, "sold": 0.0, "n": 2, "asset": 80.0}


@test
def totals_say_which_days_they_cover():
    ops = R.merge([], [answer("a", "2025-06-15", 1), answer("b", "2026-01-05", 5), answer("c", "2026-12-21", 4), answer("s", "2026-11-03", 0.05, "Outright Coupon Sale", side="S")])
    q = {r["id"]: r for r in B.windows(ops, [{"from": "2026-12-14", "to": "2027-01-14", "open": True}], TODAY)}
    assert q["period"]["bought"] == 4 and q["month"]["from"] == "2026-12-01" and q["ytd"]["bought"] == 9 and q["ytd"]["sold"] == 0.05 and q["ytd"]["year_ago"] == 1
    assert q["y1"]["from"] == "2025-12-25" and q["all"]["bought"] == 10 and q["all"]["ops"] == 4
    assert B.small(ops[2]) and not B.small(ops[3])


def soma(y0=2008, y1=2010, step=1e9):
    d, out, v = date(y0, 1, 2), [], 700e9
    while d.year <= y1:
        out.append({"d": d.isoformat(), "bills": v / 4, "coupons": v / 2, "tips": v / 8, "infl": v / 16, "frn": v / 16, "total": v})
        d += timedelta(days=7); v += step
    return out


@test
def a_years_change_is_taken_apart_and_closes():
    w = soma()
    ops = R.merge([], [answer("a", "2009-06-01", 60)])
    y = B.flows(ops, w, {"2009-03": 40e9}, "2010-12-30")[0]
    assert y["y"] == "2009" and not y["part"]
    near(y["bought"] - y["sold"] + y["rolled"] + y["infl"] - y["due"], y["chg"], 0.11)


@test
def what_falls_due_and_how_much_of_an_issue_is_owned():
    on, own = R.holdings({"soma": {"holdings": [
        {"asOfDate": "2026-12-16", "cusip": "A", "maturityDate": "2026-12-22", "parValue": "5000000000", "securityType": "Bills", "percentOutstanding": "0.05"},
        {"asOfDate": "2026-12-16", "cusip": "B", "maturityDate": "2026-12-31", "parValue": "20000000000", "securityType": "Bills", "percentOutstanding": "0.10", "changeFromPriorWeek": "100000000"},
        {"asOfDate": "2026-12-16", "cusip": "C", "maturityDate": "2027-01-15", "parValue": "10000000000", "inflationCompensation": "3000000000", "securityType": "TIPS", "percentOutstanding": "0.6999", "coupon": "2.375"},
        {"asOfDate": "2026-12-16", "cusip": "E", "maturityDate": "2050-02-15", "parValue": "10000000000", "securityType": "NotesBonds", "percentOutstanding": "0.20", "coupon": "2"},
        {"asOfDate": "2026-12-16", "cusip": "M", "maturityDate": "2050-02-15", "parValue": "1", "securityType": "Agency"}]}})
    assert on == "2026-12-16" and len(own) == 4
    d = B.due(own, on, TODAY)
    assert d["next"][0] == {"d": "2026-12-31", "bill": 20.0, "other": 0.0} and d["d30"] == 33.0 and d["d365"] == 33.0      # the bill of Dec 22 is gone, inflation top-up is paid too
    assert d["left"][0] == ["0-1", 33.0] and d["left"][5] == ["20-30", 10.0]
    q = B.issues(own)
    assert q["top"][0]["own"] == 70.0 and q["near"] == 1 and q["changed"][0]["c"] == "B" and q["bands"][6] == [60, 1, 10.0]
    last = B.last_day(R.merge([], [answer("a", "2026-12-21", 1)]), [dict(answer("a", "2026-12-21", 1), details=[{"cusip": "B", "securityDescription": "B 12/31/26", "parAmountAccepted": "1000000000"}])], own)
    assert last["ops"][0]["items"][0]["own"] == 10.0 and last["ops"][0]["cover"] == 10.0


def market(f, a="1994-01-03", z="2026-12-23"):
    d, out, k = date.fromisoformat(a), [], 0
    while d.isoformat() <= z:
        if d.weekday() < 5:
            out.append([d.isoformat(), f(k)]); k += 1
        d += timedelta(days=1)
    return out


@test
def the_tests_find_nothing_where_there_is_nothing_and_use_only_what_was_published():
    spx, y10 = market(lambda k: 1000 * 1.0003 ** k * (1 + 0.02 * math.sin(k / 9.0))), market(lambda k: 4 + math.sin(k / 77.0))
    d, own, v = date(1994, 1, 5), [], 330e9
    while d.isoformat() <= "2026-12-16":
        own.append([d.isoformat(), v]); v += 1e9 * (1 if (len(own) // 60) % 2 else -0.7); d += timedelta(days=7)
    ops = [{"id": str(k), "d": spx[4000 + 3 * k][0], "s": spx[4000 + 3 * k][0], "k": "coupon", "side": 1, "a": 2e9, "b": 4e9, "lo": "", "hi": "", "t": ""} for k in range(1400)]
    q = B.tests(own, spx, y10, ops)
    assert len(q) == 3 and not any(x["holds"] for x in q)
    assert q[0]["halves"][0]["n_up"] + q[0]["halves"][0]["n_dn"] == 180
    p = B.programmes(ops, own, spx, y10, TODAY)
    assert len(p) == len(B.PROGRAMMES) and p[-1]["to"] is None and p[-1]["spx_after"] is None


@test
def programmes_do_not_overlap_and_run_in_order():
    for a, b in zip(B.PROGRAMMES, B.PROGRAMMES[1:]):
        assert a[3] < b[2], (a[0], b[0])


@test
def the_two_names_of_the_weekly_line_must_agree():
    old = [["%d-%02d-%02d" % (1990 + k // 336, 1 + (k // 28) % 12, 1 + k % 28), 100.0 + k] for k in range(9000)]
    new = [r[:] for r in old[8000:]]
    assert F.joined(old, new)[0] == old and F.joined(old, new)[1]
    bad = [[d, v * 1.1] for d, v in new]
    assert F.joined(old, bad) == (bad, False)


class Bucket:
    def __init__(self, o=None):
        self.o = o or {}

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": io.BytesIO(self.o[Key])}

    def put_object(self, Bucket, Key, Body, **k):  # noqa: N803
        self.o[Key] = Body


def loan(i, day, due, bn, kind="Repo", rate=4.25, n=None, close="13:45"):
    return {"operationId": i, "operationType": kind, "operationDate": day, "settlementDate": day, "maturityDate": due, "closeTime": close, "acceptedCpty": n, "totalAmtSubmitted": bn * 2e9, "totalAmtAccepted": bn * 1e9,
            "details": [{"securityType": "Treasury", "amtAccepted": bn * 1e9, "percentOfferingRate": rate}, {"securityType": "Agency", "amtAccepted": 0, "percentOfferingRate": rate + 1}]}


def dollars(c, paid, due, bn, test="", cur="USD"):
    return {"operationType": "U.S. Dollar Liquidity Swap", "counterparty": c, "currency": cur, "tradeDate": M.add(paid, -1), "settlementDate": paid, "maturityDate": due, "amount": bn * 1e9, "interestRate": 4.39, "isSmallValue": test}


def desk_bank():
    """what justhodl-nyfed-markets-full keeps: a repo and a reverse repo every working day, a swap every week"""
    days = [d for d, _v in market(lambda k: 0, "2000-07-07", "2026-12-23")]
    rp = [loan("RP %s 1" % d, d, z, 5.0) for d, z in zip(days, days[1:] + ["2026-12-24"])] + [loan("RP %s 2" % d, d, z, 2.0, "Reverse Repo", 4.0, n=7) for d, z in zip(days, days[1:] + ["2026-12-24"])]
    w = [(date(2010, 9, 2) + timedelta(days=7 * k)).isoformat() for k in range(840)]
    fx = [dollars("Bank of Japan", d, M.add(d, 7), 1.0) for d in w] + [dollars("Bank of Canada", M.add("2012-01-01", k), M.add("2012-01-02", k), 0.0001, "Y") for k in range(900)] + [dollars("Bank of Japan", "2026-09-09", "2026-09-10", 5e-5, "Y", "JPY")]
    gz = lambda a, b, rows: gzip.compress(json.dumps({"payload": {a: {b: rows}}}).encode())  # noqa: E731
    return {F.DESK % "repo_ops": gz("repo", "operations", rp), F.DESK % "fxs_all": gz("fxSwaps", "operations", fx),
            F.DESK % "ambs_ops": gz("ambs", "auctions", [{"operationType": "Dollar Roll", "operationDate": "2021-03-04", "totalAmtAcceptedPar": "5000000000"}, {"operationType": "Coupon Swap", "operationDate": "2026-11-12", "totalAmtAcceptedPar": "20000000"}])}


def world(fail=()):
    """a small New York Fed and a small FRED"""
    w = soma(2002, 2026, 3e9)[:-2]

    def http(url, timeout=0, tries=0):
        for f in fail:
            if f in url:
                raise RuntimeError("HTTP 503")
        if "results/details/search" in url:
            y = url.split("startDate=")[1][:4]
            days = [d for d, _v in market(lambda k: 0, y + "-01-02", min(y + "-12-21", "2026-12-21"))]
            return json.dumps({"treasury": {"auctions": [answer("%s-%d" % (d, 0), d, 2.0, "Outright Coupon Purchase", [["T 4.250 11/15/%s" % str(int(y) + 7)[2:], 2.0]]) for d in days[::-2][::-1]]}}).encode()
        if "/soma/summary" in url:
            return json.dumps({"soma": {"summary": [{"asOfDate": x["d"], "bills": x["bills"], "notesbonds": x["coupons"], "tips": x["tips"], "tipsInflationCompensation": x["infl"], "frn": x["frn"]} for x in w]}}).encode()
        if "/soma/tsy/get/all" in url:
            return json.dumps({"soma": {"holdings": [{"asOfDate": w[-1]["d"], "cusip": "H%d" % k, "maturityDate": (date(2026, 12, 29) + timedelta(days=9 * k)).isoformat(), "parValue": "9000000000", "securityType": "NotesBonds", "percentOutstanding": "0.3", "coupon": "3"} for k in range(300)]}}).encode()
        if url.endswith(".csv"):
            return FILE.encode()
        if "operational-details" in url:
            old = [("%d/1/%d - %d/20/%d" % (m, y, m, y), "The Desk plans to purchase approximately $80 billion over the noted monthly period.") for y in range(2015, 2024) for m in range(1, 12)]
            return page([("12/14/2026 - 1/14/2027", TXT)] + old).encode()
        if "/rp/all/" in url:
            return json.dumps({"repo": {"operations": [loan("RP 122426 2", "2026-12-24", "2026-12-28", 0.85, "Reverse Repo", 4.0, n=1)]}}).encode()
        if "/fxs/usdollar/" in url:
            return json.dumps({"fxSwaps": {"operations": [dollars("European Central Bank", "2026-12-17", "2027-01-07", 0.3465)]}}).encode()
        if "stlouisfed" in url:
            i = url.split("series_id=")[1].split("&")[0]
            q = market(lambda k: 4.0) if i == "DGS10" else [[x["d"], x["total"] / 1e6] for x in w]
            return json.dumps({"observations": [{"date": d, "value": str(v)} for d, v in q]}).encode()
        raise AssertionError(url)
    return http


def go(b, http):
    was = (F.client, F.http, F.fred_key, F.time.sleep)
    F.client, F.http, F.fred_key, F.time.sleep = (lambda: b), http, (lambda: "k"), (lambda s: None)
    try:
        return F.run({}, datetime(2026, 12, 24, 22, 40, tzinfo=timezone.utc), log=lambda *_: None)
    finally:
        F.client, F.http, F.fred_key, F.time.sleep = was


def markets():
    q = market(lambda k: 1000 + k * 0.7)
    return {F.SPX: json.dumps({"d": [x[0] for x in q], "c": [x[1] for x in q]}).encode(), F.BUYERS: json.dumps({"history": [{"m": "2026-03", "auction_addons": 50.0}]}).encode(), **desk_bank()}


@test
def a_whole_run_and_then_a_second_one_from_the_bank():
    b = Bucket(markets())
    r = go(b, world())
    d = json.loads(gzip.decompress(b.o[F.DOC]))
    h = json.loads(gzip.decompress(b.o[F.HIST]))
    assert r["last"] == ["2026-12-21", 2.0] and d["plan"]["next"]["d"] == "2027-01-05" and not d["notes"], d["notes"]
    assert len(h["d"]) == len(h["own"]) == len(h["left"]["10+"]) == len(h["y10"]) and h["months"]["m"][0] == "2005-01" and d["today"] == TODAY
    asked = []
    again = world()
    r = go(b, lambda u, *a, **k: (asked.append(u), again(u))[1])
    assert sum("results/details/search" in u for u in asked) == 1 and r["count"]["ops"] == d["count"]["ops"]           # six weeks, not twenty years
    for word in ("stlouisfed", "api_key"):
        assert word not in json.dumps({k: v for k, v in d.items() if k != "sources"})


@test
def a_silent_source_costs_a_day_not_the_page():
    b = Bucket(markets())
    go(b, world())
    go(b, world(fail=("current-schedule", "operational-details", "/soma/tsy/", "stlouisfed")))
    d = json.loads(gzip.decompress(b.o[F.DOC]))
    assert d["plan"]["next"]["d"] == "2027-01-05" and "last good copy of 2026-12-24" in d["notes"]["schedule"] and d["due"]["d365"] > 0
    b2, was = Bucket(markets()), None
    try:
        go(b2, world(fail=("newyorkfed",)))
        raise SystemExit("it published an empty page")
    except RuntimeError as ex:
        was = str(ex)
    assert F.DOC not in b2.o and "could not be read" in was


# ------------------------------------------------------------------------------------------------ repo, reverse repo and swaps
OLD = json.load(open(os.path.join(HERE, "..", "source", "fm_old.json"), encoding="utf-8"))


@test
def the_kept_history_is_whole():
    w = OLD["weeks"]
    assert len(w) == 338 and w[0][0] == "1996-06-26" and w[-1][0] == "2002-12-11"
    assert all((date.fromisoformat(b[0]) - date.fromisoformat(a[0])).days == 7 for a, b in zip(w, w[1:])) and all(r[2] >= r[3] > 0 for r in w)
    q, by = dict(map(tuple, OLD["quarters"])), {r[0]: r[1] for r in w}
    for d in ("1997-12-31", "1998-09-30", "1999-03-31", "1999-06-30"):       # quarters that end on a Wednesday: two releases, one number
        assert by[d] == q[d], d
    assert q["1999-12-31"] == 140640 and q["1945-12-31"] == 0
    s = M.open_by_day(M.old_swaps(OLD), "2010-07-15")
    near(s["2008-12-10"], 582.575, 0.001)                                   # the weekly balance sheet of that day


@test
def money_is_out_from_the_day_it_is_paid_to_the_day_before_it_is_due():
    a = M.operation(loan("A", "2026-12-24", "2026-12-28", 5.0))
    o = M.open_by_day([a], "2027-01-10")
    assert sorted(o) == ["2026-12-24", "2026-12-25", "2026-12-26", "2026-12-27"] and o["2026-12-27"] == 5.0
    assert sorted(M.open_by_day([a], "2026-12-25")) == ["2026-12-24", "2026-12-25"]
    near(a["r"], 4.25), near(a["b"], 10.0)
    assert M.operation(loan("B", "2001-03-01", "2001-03-02", 1.0, "Matched Sale Purchase"))["k"] == "rev"
    assert M.operation(loan("C", "2001-03-01", "2001-03-02", 1.0, "Securities Lending")) is None


@test
def a_swap_in_both_files_counts_once():
    a, b = M.swap(dollars("Bank of Japan", "2010-07-15", "2010-10-07", 0.001)), M.old_swaps({"swaps": [["Bank of Japan", "2010-07-13", "2010-07-15", "2010-10-07", 1.0, 1.21]]})
    assert len(M.merge(b, [a], M.sw_key)) == 1



@test
def a_years_highest_day_is_a_working_day_and_a_tie_goes_to_the_day_it_began():
    d = [(date(2026, 1, 1) + timedelta(days=i)).isoformat() for i in range(364)]
    daily = [[x, 0.48 if "2026-01-02" <= x <= "2026-01-07" else 0.1] for x in d if x != "2026-01-01"]
    row = lambda w: M.years({"swaps": w}, {"swaps": daily}, "2026-12-27")[-1]["swaps"]  # noqa: E731
    assert row([["2026-01-01", 9.0], ["2026-01-07", 0.481], ["2026-12-16", 0.1]])[2:] == [0.48, "2026-01-02"]
    assert row([["2026-03-18", 60.0]])[2:] == [60.0, "2026-03-18"]                          # what only the weekly line knows still counts
    assert M.years({"rrp": [["2026-01-07", 3.0]]}, {}, "2026-12-27")[-1]["rrp"] == [3.0, 3.0, 3.0, "2026-01-07"]


@test
def the_newest_level_carries_its_change_on_a_year_and_its_peak():
    rows = [["2025-12-17", 5.0], ["2026-09-16", 9.0], ["2026-12-09", 2.0], ["2026-12-16", 3.0]]
    x = M.level(rows, [["2026-06-30", 40.0]])
    assert x["bn"] == 3.0 and x["w1"] == 1.0 and x["w52"] == -2.0 and x["ago"] == 5.0 and x["peak"] == [40.0, "2026-06-30"] and x["w4"] is None


@test
def the_three_tools_come_out_of_a_whole_run():
    b = Bucket(markets())
    r = go(b, world())
    d, h = json.loads(gzip.decompress(b.o[F.MONEY])), json.loads(gzip.decompress(b.o[F.MONEYH]))
    assert r["money"]["as_of"]["rrp"] == "2026-12-24" and d["version"] == F.VERSION and not d["notes"]
    assert d["rrp"]["day"]["bn"] == 0.85 and d["rrp"]["day"]["n"] == 1 and d["rrp"]["day"]["before"]["n"] == 7 and d["rrp"]["open"] == 0.85
    assert d["repo"]["day"]["d"] == "2026-12-23" and d["repo"]["open"] == 0.0 and d["repo"]["day"]["real"]["bn"] == 5.0
    assert ["European Central Bank", 0.3465, "2026-12-17", "2027-01-07", 4.39] in d["swaps"]["now"] and d["swaps"]["foreign"]["n"] == 1
    n = len(h["d"])
    assert h["d"][0] == "1945-12-31" and h["d"] == sorted(h["d"]) and all(len(h[k]) == n for k in ("repo", "repo_f", "rrp", "rrp_f", "rrp_o", "sw", "net", "spx")) and all(len(v) == n for v in h["by"].values())
    i = h["d"].index("1999-12-29")
    assert h["repo"][i] == 122.87 and h["rrp"][i] == 33.727 and h["sw"][i] is None and h["rrp"][0] is None
    m = len(h["days"]["d"])
    assert h["days"]["d"][0] == "2000-07-07" and "2024-12-25" not in h["days"]["d"] and all(len(v) == m for v in h["days"].values())
    e = {x["id"]: x for x in d["episodes"]}
    assert e["y2k"]["repo"] == [140.64, "1999-12-31"] and e["sep11"]["swaps"] == [19.55, "2001-09-13"] and e["y2k"]["swaps"] is None and e["gfc"]["spx_low"] is not None
    y = {x["y"]: x for x in d["years"]}
    assert y["1999"]["repo"][2:] == [140.64, "1999-12-31"] and y["1998"]["swaps"] is None and len(d["years"]) == 31
    assert d["swaps"]["bonds"] == [["2021", 0.0, 5.0, "2021-03-04"], ["2026", 0.02, 0.0, "2026-11-12"]]
    json.dumps([d, h], allow_nan=False)


@test
def a_fault_in_the_three_tools_never_holds_the_purchases_back():
    q = markets()
    q.pop(F.DESK % "repo_ops")
    b = Bucket(q)
    r = go(b, world())
    d = json.loads(gzip.decompress(b.o[F.DOC]))
    assert r["money"] is None and F.MONEY not in b.o and d["last_day"]["bought"] == 2.0 and "not renewed today" in d["notes"]["repo, reverse repo and swaps"]
    b = Bucket(markets())
    go(b, world(fail=("/rp/all/", "/fxs/")))                                  # the newest answers are missing: the kept ones carry the page
    m = json.loads(gzip.decompress(b.o[F.MONEY]))
    assert m["rrp"]["day"]["d"] == "2026-12-23" and "newest repo operations" in m["notes"]


def wednesdays(a, z):
    out = []
    while a <= z:
        out.append(a)
        a = M.add(a, 7)
    return out


def owed(**more):
    """weekly lines in millions: a quiet window, a jump in March 2023, one old and one new programme"""
    w = wednesdays("2002-12-18", "2026-12-23")
    f = {i: [[d, 0.0] for d in w] for i in L.IDS}
    f["WLCFLPCL"] = [[d, 150000.0 if "2023-03-10" < d < "2023-04-10" else 2000.0] for d in w]
    f["RESPPALTNWW"] = [[d, 400000.0 if "2008-06" < d < "2009-06" else 0.0] for d in w]
    f["H41RESPPALDKNWW"] = [[d, 60000.0 if "2023-03-10" < d < "2025-03-01" else 0.0] for d in w]
    f["WLCFTALFL"] = [[d, 40000.0 if "2009-06" < d < "2012-01" else 3000.0 if "2020-07" < d < "2023-12" else 0.0] for d in w]
    f["WLCFLL"] = [[d, sum(dict(map(tuple, f[i]))[d] for i in ("WLCFLPCL", "H41RESPPALDKNWW")) + (40000.0 if "2009-06" < d < "2012-01" else 0.0)] for d in w]
    f["BORROWW"] = [[d, 300.0] for d in wednesdays("1975-01-08", "2020-09-09")]
    f["DPCREDIT"] = [["2003-01-09", 2.25], ["2026-12-10", 4.25], ["2026-12-23", 4.25]]
    return {**f, **more}


@test
def the_discount_window_and_the_emergency_programmes_add_up_to_the_feds_own_total():
    d = L.build(owed(), "now", {}, {})
    assert d["checks"] == {"weeks": 1254, "same": 1254, "off": []}                       # the second facility's loans in the first one's line are left out
    w, p = d["window"], {x["id"]: x for x in d["programmes"]}
    assert w["bn"] == 2.0 and w["peak"] == [152.0 - 2.0, "2023-03-15"] and w["waves"][0]["d"] == "2023-03-15" and w["waves"][0]["weeks"] == 4 and w["rate"] == [4.25, "2026-12-23", "2026-12-10"]
    assert d["history"]["window"][0] == 0.3 and d["history"]["d"][0] == "1996-01-03" and d["history"]["rescue"][0] is None and len(d["history"]["d"]) == len(d["history"]["window"]) == len(d["history"]["rescue"])
    assert set(p) == {"taf", "talf09", "btfp"} and p["taf"]["peak"] == [400.0, "2008-06-04"] and p["talf09"]["last"] < "2012" and p["btfp"]["now"] == 0.0
    assert d["rescue"]["years"][0][0] == 2002 and [y for y in w["years"] if y[0] == 2023][0][1] == 150.0
    n = {}
    q = owed(H0RESPPALDGNWW=[])
    assert "aig" not in {x["id"] for x in L.build(q, "now", n, {})["programmes"]} and n == {"programme aig": "not read"}
    try:
        L.build(owed(WLCFLPCL=[]), "now", {}, {})
        assert False, "a window without its largest line must not be shown"
    except RuntimeError:
        pass


@test
def every_loan_is_listed_once_and_added_up_once():
    a = [M.operation(loan("RP 1", "2026-12-18", "2026-12-21", 1.0)), M.operation(loan("RP 2", "2026-12-21", "2026-12-22", 0.001)), M.operation(loan("RP 3", "2026-12-23", "2026-12-28", 20.0))]
    assert [(x["d"], x["bn"], x["due"], x["by"]) for x in M.singles(a)] == [("2026-12-23", 20.0, "2026-12-28", {"T": 20.0}), ("2026-12-18", 1.0, "2026-12-21", {"T": 1.0})]
    t = {x[0]: x for x in M.lent(a, "2026-12-24")}
    assert t["week"][2:] == [20.0, 2, 1] and t["year"][2] == 21.0 and t["all"][1] == "2026-12-18" and t["y1"][1] == "2025-12-25"


@test
def the_phones_spikes_are_days_far_above_the_usual():
    import phone_fed as P
    days = [d for d, _v in market(lambda k: 0, "2026-01-02", "2026-12-23")]
    g = [[d, 3.0 + (k % 3)] for k, d in enumerate(days)]
    g[150][1], g[200][1] = 30.0, 11.0                                                   # 26 above the usual, and 7: too small to count
    s = P.spikes(g)
    assert s == [(days[150], 26.0)]
    assert P.turn("2026-03-31", days) == "quarter end" and P.turn("2026-04-01", days) == "start of the quarter" and P.turn("2026-05-29", days) == "month end" and P.turn("2026-09-15", days) == "middle of the month" and P.turn("2026-09-23", days) == ""
    l = P.line("x", g, days[-1], "", max)
    assert l["from"] == "2026-01-07" and l["last"] == "2026-12-23" and max(l["v"]) == 30.0 and len(l["v"]) == 51
    assert P.unpack({"d0": 10277, "gap": [3, 1], "v": [1, None, 2]}) == [("1998-02-20", 1), ("1998-02-24", 2)]


@test
def the_phone_gets_its_copies_from_the_same_run():
    b = Bucket(markets())
    r = go(b, world())
    got = {k: json.loads(v) for k, v in b.o.items() if k.startswith("data/moves/")}
    assert F.LOANS in b.o and r["window"][0] == "2026-12-16" and r["bytes"]["phone"] == len(got)
    d = got["data/moves/fedlend.json"]
    assert d["repo"]["recent"][0]["bn"] == 5.0 and d["rrp"]["last"] == ["2026-12-24", 0.85] and d["swaps"]["out"][0][0] == "European Central Bank" and d["repo"]["years"][0][0] == "1996"
    assert got["data/moves/fedbuy.json"]["last"]["bought"] == 2.0 and "data/moves/fedrepo.json" not in got             # the repo desk's document is not there: that part keeps its last file
    assert got["data/moves/fed/repo.json"]["from"] == "1996-06-26" and max(got["data/moves/fed/repo.json"]["v"]) >= 5.0


if __name__ == "__main__":
    for f in TESTS:
        f()
    print("%d tests passed" % len(TESTS))
