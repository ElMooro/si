"""Dependency-free checks for the catalyst calendar's kept-document sources (real documents of 2026-11-26, cut by ops 6972)."""
import gzip
import json
import sys
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent / "source"), str(HERE.parents[2] / "shared")]
import catalyst_sources as CS  # noqa: E402

FX = json.loads(gzip.decompress((HERE / "fixtures" / "kept-documents-2026-11-26.json.gz").read_bytes()))
TODAY = date(2026, 11, 26)
SHAPE = {"date", "time", "type", "title", "subtitle", "impact", "source", "url", "size_billions"}


def check(cond, msg):
    if not cond:
        raise SystemExit("FAIL " + msg)


def well_formed(events, kind):
    for e in events:
        check(SHAPE <= set(e), "%s: the calendar's own fields are all there (%s)" % (kind, sorted(SHAPE - set(e))))
        check(e["type"] == kind and e["impact"] in CS.IMPACTS, "%s: type and impact" % kind)
        check(TODAY <= date.fromisoformat(e["date"]) <= date(2027, 1, 25), "%s: inside the window (%s)" % (kind, e["date"]))
        check(e["title"] and "None" not in e["title"] and "None" not in (e["subtitle"] or ""), "%s: nothing printed as None (%s)" % (kind, e["title"]))


def test_economic_calendar():
    doc = FX["econ-calendar"]
    ev = CS.econ_events(doc, TODAY, 60)
    well_formed(ev, "ECON")
    rows = [r for r in doc["upcoming"] + doc["this_week"] if not r.get("released") and r["date"] >= "2026-11-26"]
    keys = {(r["date"], r.get("time_utc"), r.get("country"), r["event"].strip()) for r in rows}
    check(len(ev) == len(keys) > 5, "one event for each release not yet out, none twice (%d of %d)" % (len(ev), len(keys)))
    first = next(e for e in ev if e["title"] == "Housing Starts YoY (Oct)")
    check(first["country"] == "Japan" and first["consensus"] == 2.0 and first["previous"] == -2.7, "the figures are the document's")
    check(first["subtitle"] == "Japan · consensus 2% · previous -2.7%", "subtitle reads the figures with their unit: " + first["subtitle"])
    check(all(e["impact"] == "HIGH" for e in ev if e["tier1"]), "a tier-one release is high impact")
    unit = CS.econ_events({"upcoming": [dict(doc["upcoming"][1], unit="K", consensus=4, previous=-12.5), dict(doc["upcoming"][1], event="Trade balance", unit="EUR bn", consensus=1.2, previous=None)]}, TODAY, 60)
    check(unit[0]["subtitle"].endswith("consensus 4K \u00b7 previous -12.5K") and unit[1]["subtitle"].endswith("consensus 1.2 EUR bn"), "a figure keeps the document's own unit: %s | %s" % (unit[0]["subtitle"], unit[1]["subtitle"]))
    check(CS.econ_events({"upcoming": [dict(doc["upcoming"][1], released=True)]}, TODAY, 60) == [], "a released figure is not ahead")
    check(CS.econ_events(None, TODAY, 60) == [] and CS.econ_events({"upcoming": "x"}, TODAY, 60) == [], "a missing or misshapen document gives nothing")


def test_wider_earnings():
    doc = FX["finviz-earnings-calendar"]
    ev = CS.earnings_wide_events(doc, TODAY, 60)
    well_formed(ev, "EARNINGS")
    names = [r["ticker"] for d in doc["calendar"] if d["date"] >= "2026-11-26" for r in d["reporters"]]
    check(len(ev) == len(set(names)) > 0, "every company on the kept calendar from today on, once")
    check(all(e["ticker"] and e["title"] == e["ticker"] + " earnings" for e in ev), "named by ticker")
    big = [e for e in ev if e["market_cap_usd"] and e["market_cap_usd"] >= 1e11]
    check(all(e["impact"] == "HIGH" for e in big), "the largest are high impact")
    skip = ev[0]["ticker"]
    check(all(e["ticker"] != skip for e in CS.earnings_wide_events(doc, TODAY, 60, have=[skip.lower()])), "a company the tracker already lists is not added again")
    check(CS.earnings_wide_events(doc, date(2026, 12, 30), 60) == [], "nothing is carried past the kept calendar's own dates")


def test_ipos_lockups_quarter_end_russell():
    ipo = CS.ipo_events({"upcoming": [{"symbol": "abcd", "company": "Abcd Inc", "date": "2026-12-03", "exchange": "NYSE", "price_low": 18, "price_high": 20, "price_mid": 19, "shares_offered": 40000000}]}, TODAY, 60)
    well_formed(ipo, "IPO")
    check(ipo[0]["title"] == "ABCD IPO" and ipo[0]["size_billions"] == 0.76 and ipo[0]["impact"] == "MEDIUM", "deal size is price times shares")
    check("$18–$20" in ipo[0]["subtitle"], "price range shown: " + ipo[0]["subtitle"])
    check(CS.ipo_events(FX["ipo-pipeline"], TODAY, 60) == [], "an IPO dated before today is not ahead")
    real = CS.ipo_events(FX["ipo-pipeline"], date(2026, 11, 25), 60)
    check(len(real) == 1 and real[0]["ticker"] == "CPHY" and real[0]["size_billions"] is None and real[0]["impact"] == "LOW", "the kept pipeline's own row, no size invented")
    check(CS.lockup_events(FX["lockup-expiration"], TODAY, 60) == [], "no lock-up in the kept document, none on the calendar")
    lock = CS.lockup_events({"imminent_lockups_7d": [{"symbol": "XYZ", "company_name": "Xyz", "ipo_date": "2026-06-01", "lockup_expiration_date": "2026-11-28"}],
                             "approaching_lockups_21d": [{"symbol": "XYZ", "lockup_expiration_date": "2026-11-28"}]}, TODAY, 60)
    well_formed(lock, "LOCKUP")
    check(len(lock) == 1 and lock[0]["subtitle"] == "Xyz · IPO 2026-06-01", "one row per company")
    q = CS.quarter_end_events(FX["rebalance-radar"], TODAY, 60)
    well_formed(q, "QUARTER_END")
    check(q[0]["date"] == "2026-12-31" and q[0]["url"] == "/flow-dates.html" and CS.quarter_end_events(None, TODAY, 20) == [], "quarter-end from the exchange calendar")
    check(CS.opex_events(date(2019, 4, 1), 25)[0]["date"] == "2019-04-18", "an expiry on Good Friday moves to the Thursday")
    check(CS.russell_events(FX["russell-recon-frontrun"], TODAY, 60) == [], "the reconstitution is 211 days off: not on a 60-day calendar")
    r = CS.russell_events(FX["russell-recon-frontrun"], date(2027, 6, 1), 60)
    check(len(r) == 1 and r[0]["date"] == "2027-06-25" and r[0]["type"] == "REBALANCE", "and on it once it is inside the window")


def test_holidays():
    rows = [{"date": "2026-11-26", "exchange": "NYSE", "name": "Thanksgiving", "status": "closed"},
            {"date": "2026-11-26", "exchange": "NASDAQ", "name": "Thanksgiving", "status": "closed"},
            {"date": "2026-11-27", "exchange": "NYSE", "name": "Thanksgiving", "status": "early-close", "open": "2026-11-27T14:30:00.000Z", "close": "2026-11-27T18:00:00.000Z"},
            {"date": "2026-12-25", "exchange": "NYSE", "name": "Christmas", "status": "closed"},
            {"date": "2027-07-05", "exchange": "NYSE", "name": "Independence Day", "status": "closed"}, {"name": "no date"}, "junk"]
    ev = CS.holiday_events(rows, TODAY, 60)
    well_formed(ev, "MARKET_HOLIDAY")
    check([(e["date"], e["status"]) for e in ev] == [("2026-11-26", "closed"), ("2026-11-27", "early-close"), ("2026-12-25", "closed")], "one row a day, closures and early closes")
    check(ev[0]["subtitle"] == "NASDAQ, NYSE" and ev[1]["time"] == "18:00" and ev[1]["title"] == "Thanksgiving (early close)", "exchanges and the early close hour")


def test_calendar_rules():
    check(CS.third_friday(2026, 12) == date(2026, 12, 18) and CS.third_friday(2027, 1) == date(2027, 1, 15), "third Fridays")
    opex = CS.opex_events(TODAY, 60)
    well_formed(opex, "OPEX")
    check([e["date"] for e in opex] == ["2027-01-15"], "monthly expirations ahead; December's is the quad witching the calendar already lists")
    check([e["date"] for e in CS.opex_events(date(2026, 1, 1), 120)] == ["2026-01-16", "2026-02-20", "2026-04-17"], "a quarter month is never listed twice")
    vix = CS.vix_expiry_events(TODAY, 60)
    well_formed(vix, "VIX_EXPIRY")
    check([e["date"] for e in vix] == ["2026-12-16", "2027-01-20"], "VIX settles 30 days before the next third Friday: %s" % [e["date"] for e in vix])
    got = [e["date"] for e in CS.vix_expiry_events(date(2026, 1, 1), 400)]
    check(all(date.fromisoformat(x).weekday() == 2 for x in got if x != "2026-05-19") and "2026-05-19" in got, "a Wednesday, or the day before when that Friday is a holiday (Juneteenth 2026)")


def taiwan(month="2026-10", filing="2026-11", filed=13):
    return {"schema": "taiwan-revenue.v1", "ok": True, "month": month,
            "chain": {"all": {"companies": 54, "yoy": 65.95}, "pulse": {"companies": 54, "growing": 53, "at_record": 27}},
            "in_progress": {"month": filing, "filed": 254, "expected": 1990, "chain_filed": filed}}


def test_taiwan_monthly_sales():
    # 2026-12-07: the reading's last whole month is October (whole on 10 November); November is being filed, due 10 December
    ev = CS.taiwan_sales_events(taiwan(), date(2026, 12, 7), 60)
    check([(e["date"], e["title"]) for e in ev] == [
        ("2026-11-10", "Taiwan hardware chain: October sales +66.0% on the year"),
        ("2026-12-10", "Taiwan monthly sales due: November"),
        ("2027-01-11", "Taiwan monthly sales due: December")], "the month last filed whole, then each deadline in the window: %s" % [(e["date"], e["title"]) for e in ev])
    check(all(SHAPE <= set(e) and e["type"] == "TAIWAN_SALES" and e["impact"] in CS.IMPACTS and e["url"] == "/taiwan-revenue.html" for e in ev), "the calendar's own fields")
    check("13 of 54 chain companies have filed so far" in ev[1]["subtitle"] and "filed so far" not in ev[2]["subtitle"], "who has filed is said of the month being filed only")
    check("53 of 54 chain companies growing, 27 at a record" in ev[0]["subtitle"], "the whole month's breadth")
    check(date(2027, 1, 10).weekday() == 6 and CS._deadline(2027, 1) == date(2027, 1, 11) and CS._deadline(2026, 12) == date(2026, 12, 10), "a deadline on a weekend moves to the Monday")
    # the day after the deadline the bank's reading moves on a month; the calendar follows it
    later = CS.taiwan_sales_events(taiwan("2026-11", "2026-12", 0), date(2026, 12, 11), 60)
    check([e["date"] for e in later] == ["2026-12-10", "2027-01-11"], "after the month turns (10 February is a day past the window): %s" % [e["date"] for e in later])
    check(later[0]["title"] == "Taiwan hardware chain: November sales +66.0% on the year", later[0]["title"])
    check("filed so far" not in later[1]["subtitle"], "nobody has filed December yet: nothing is said")
    for nothing in (None, {}, {"ok": False, "why": "no month is whole yet"}, {"month": "bad"}, {"month": "2026-10"}):
        got = CS.taiwan_sales_events(nothing, date(2026, 12, 7), 60)
        check(all(e["title"].startswith("Taiwan monthly sales due") for e in got), "without a reading there is no figure: %s" % got)
    check(CS.taiwan_sales_events(taiwan(), date(2026, 12, 7), 60, back_days=10)[0]["date"] == "2026-12-10", "a month that became whole long ago is not listed again")


def test_bank_day_and_german_states():
    rule = {"date": "2027-01-08", "type": "BANK_EARNINGS"}
    jpm = {"date": "2027-01-14", "type": "EARNINGS", "ticker": "JPM"}
    check(CS.drop_guessed_bank_day([rule, jpm]) == [jpm], "a dated bank report replaces the rule's usual day")
    check(CS.drop_guessed_bank_day([rule]) == [rule], "with no dated report the usual day stays")
    row = {"date": "2027-01-05", "country": "Germany", "event": "Bavaria CPI YoY (Dec)", "impact": "HIGH"}
    doc = {"upcoming": [row, dict(row, event="Inflation Rate YoY Prel (Dec)")]}
    got = {e["title"]: e["impact"] for e in CS.econ_events(doc, date(2026, 12, 23), 60)}
    check(got == {"Bavaria CPI YoY (Dec)": "MEDIUM", "Inflation Rate YoY Prel (Dec)": "HIGH"}, str(got))


def test_dedupe():
    a = {"date": "2026-12-18", "type": "EARNINGS", "title": "X earnings", "ticker": "X", "source": "one"}
    b = dict(a, source="two")
    c = dict(a, ticker="Y", title="Y earnings")
    check(CS.dedupe([a, b, c]) == [a, c], "the same event from two sources is listed once, the first source kept")


def main():
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("OK %d checks groups" % len(tests))


if __name__ == "__main__":
    main()
# 2026-12-07: deployed as 2.1.0 with Taiwan's monthly filing dates; dry run ops 7295.
