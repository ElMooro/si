"""justhodl-lobbying tests (pure parts)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lb_build as B  # noqa: E402


def f(t, y, p, reg, client, inc=None, exp=None, posted="2025-04-20T10:00:00", uuid=None, rid=None, issues=("TAX",)):
    return {"filing_uuid": uuid or "%s-%s-%s-%s" % (reg, t, y, posted), "filing_type": t, "filing_year": y, "filing_period": p, "dt_posted": posted,
            "registrant": {"id": rid or hash(reg) % 10000, "name": reg}, "client": {"name": client}, "income": inc, "expenses": exp,
            "lobbying_activities": [{"general_issue_code": i} for i in issues]}


def t_names():
    assert B.clean("The Walt Disney Company") == "WALT DISNEY" and B.clean("Exxon Mobil Corporation") == "EXXON MOBIL"
    assert B.queries("XOM", "Exxon Mobil Corporation") == ["EXXON MOBIL", "EXXONMOBIL"]
    assert B.queries("T", "AT&T Inc.") == ["AT&T"]
    vs = B.variants("AAPL", "Apple Inc.")
    assert B.matches("APPLE, INC.", vs) and B.matches("WILMERHALE ON BEHALF OF APPLE INC.", vs)
    assert not B.matches("APPLETON INTERNATIONAL AIRPORT", vs) and not B.matches("U.S. APPLE ASSOCIATION", vs) and not B.matches("APPLE HOSPITALITY REIT", vs)
    g = B.variants("GE", "GE Aerospace")
    assert B.matches("GENERAL ELECTRIC COMPANY DBA GE AEROSPACE", g) and not B.matches("PORTLAND GENERAL ELECTRIC", g)
    assert not B.matches("GE VERNOVA POWER CONVERSION AND STORAGE FKA GENERAL ELECTRIC COMPANY", g)
    aig = B.variants("AIG", "American International Group, Inc.")
    assert aig[:2] == ["AMERICAN INTERNATIONAL GROUP", "AMERICAN INTERNATIONAL"], aig
    assert B.matches("AMERICAN INTERNATIONAL GROUP, INC.", aig) and not B.matches("AMERICAN AIRLINES", aig) and not B.matches("AMERICAN EXPRESS", aig)
    so = B.variants("SO", "The Southern Company")
    assert B.matches("SOUTHERN COMPANY SERVICES, INC.", so) and B.matches("THE SOUTHERN COMPANY", so)
    assert not B.matches("SOUTHERN CALIFORNIA EDISON", so) and not B.matches("SOUTHERN STATES COOPERATIVE", so)
    assert B.variants("UNH", "UnitedHealth Group Incorporated")[:2] == ["UNITEDHEALTH GROUP", "UNITEDHEALTH"]


def t_spend():
    fl = [B.slim(x) for x in [
        f("Q1", 2025, "first_quarter", "EXXON MOBIL CORP", "EXXON MOBIL CORP", exp="2780000.00", rid=1),
        f("Q1", 2025, "first_quarter", "AKIN GUMP", "EXXON MOBIL CORP", inc="50000.00", rid=2),
        f("1A", 2025, "first_quarter", "AKIN GUMP", "EXXON MOBIL CORP", inc="60000.00", rid=2, posted="2025-05-01T10:00:00"),
        f("Q1Y", 2025, "first_quarter", "STEPTOE", "EXXONMOBIL", rid=3),
        f("RR", 2025, None, "NEWFIRM", "EXXON MOBIL", rid=4),
        f("Q2", 2025, "second_quarter", "EXXON MOBIL CORP", "EXXON MOBIL CORP", exp="1840000.00", rid=1),
        f("Q4", 2024, "fourth_quarter", "EXXON MOBIL CORP", "EXXON MOBIL CORP", exp="3000000.00", rid=1, issues=("ENG", "TAX")),
        f("YY", 2005, "year_end", "EXXON MOBIL CORP", "EXXON MOBIL CORP", exp="3560000.00", rid=1)]]
    assert fl[0]["self"] and not fl[1]["self"] and fl[3]["amt"] == 0.0 and fl[4]["amt"] is None
    sp = B.spend(fl)
    q1 = sp[(2025, "Q1")]
    assert q1["total"] == 2780000 and q1["in_house"] == 2780000 and q1["outside"] == 60000 and q1["firms"] == {"AKIN GUMP": 60000.0}, q1
    assert sp[(2005, "H2")]["total"] == 3560000
    assert B.years_of(sp) == {2025: 4620000, 2024: 3000000, 2005: 3560000}
    c = B.company("XOM", "Exxon Mobil", "Energy", sp, [(2025, "Q1"), (2025, "Q2")], [(2024, "Q4")])
    assert c["spend"] == 4620000 and c["prev"] == 3000000 and c["chg_pct"] == 54.0 and c["in_house"] == 4620000 and c["outside_paid"] == 60000, c
    w, b = B.windows({(2025, "Q3"), (2025, "Q4"), (2026, "Q1"), (2026, "Q2"), (2026, "Q3")})
    assert w == [(2025, "Q4"), (2026, "Q1"), (2026, "Q2"), (2026, "Q3")] and b is None
    w, b = B.windows({(y, "Q%d" % q) for y in (2024, 2025) for q in (1, 2, 3, 4)})
    assert w[0] == (2025, "Q1") and b == [(2024, "Q1"), (2024, "Q2"), (2024, "Q3"), (2024, "Q4")]
    only_firms = B.spend([B.slim(f("Q3", 2025, "third_quarter", "AKIN GUMP", "NVIDIA CORP", inc="90000.00", rid=9)), B.slim(f("Q3", 2025, "third_quarter", "OTHER LLP", "NVIDIA", inc="30000.00", rid=8))])
    assert only_firms[(2025, "Q3")]["total"] == 120000
    br = B.from_bank({"u": "x", "t": "Q2", "y": 2025, "q": 2, "p": "2025-07-20T10:00:00-04:00", "ri": 1, "rn": "EXXON MOBIL CORP", "ci": 5, "cn": "EXXON MOBIL CORP", "s": True, "a": 1840000.0, "i": ["TAX"]})
    assert br["p"] == "second_quarter" and br["self"] and br["amt"] == 1840000.0
    assert B.from_bank({"t": "Q2", "y": 2025, "q": 2, "rn": "X", "cn": "Y", "a": None})["amt"] is None
    assert B.from_bank({"t": "Q2Y", "y": 2025, "q": 2, "rn": "X", "cn": "Y", "a": None})["amt"] == 0.0
    assert c["firms"] == [["AKIN GUMP", 60000]] and c["issues"][0][0] == "Taxes"
    tot = B.totals([c], {2024: 4, 2025: 4})
    assert tot == [[2024, 3000000, 1, 4], [2025, 4620000, 1, 4]]
    doc = {"members": 503, "top": [c], "companies": [c], "totals": tot, "window": ["2025-Q1", "2025-Q2"], "window_before": ["2024-Q4"]}
    t = B.read_line(doc)
    assert "$0.00 billion" in t and "2025-Q1 to 2025-Q2" in t and "+54% on the four quarters before" in t and "Exxon Mobil, $4.6 million" in t, t


if __name__ == "__main__":
    n = 0
    for k, v in list(globals().items()):
        if k.startswith("t_") and callable(v):
            v()
            n += 1
    print("ok %d tests" % n)
