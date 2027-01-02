"""tests for es_build (pure)"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import es_build as B  # noqa: E402

MEMBERS = [("XOM", "Exxon Mobil Corporation", "Energy"), ("SO", "Southern Company", "Utilities"), ("DUK", "Duke Energy", "Utilities"),
           ("MMM", "3M Company", "Industrials"), ("AES", "The AES Corporation", "Utilities")]


def t_core_and_parents():
    assert B.core("Exxon Mobil Corporation") == "EXXON MOBIL"
    assert B.core("THE AES CORP") == "AES"
    assert B.core("Alphabet Inc. (Class C)") == "ALPHABET"
    p = B.parents("EXXON MOBIL CORP (60%); SOUTHERN CO (40%)")
    assert p == [("EXXON MOBIL", 0.6, "EXXON MOBIL CORP"), ("SOUTHERN", 0.4, "SOUTHERN CO")], p


def t_matcher():
    f = B.matcher(MEMBERS)
    assert f("EXXON MOBIL") == "XOM" and f("SOUTHERN") == "SO" and f("DUKE ENERGY CAROLINAS") == "DUK" and f("3M") == "MMM"
    assert f("SOUTHERN CALIFORNIA EDISON") is None and f("AES") == "AES" and f("AESOP FARMS") is None
    assert B.matcher([("XOM", "ExxonMobil Corporation", "Energy")])("EXXON MOBIL") == "XOM"


def t_rows_and_totals():
    fac = [{"facility_id": 1, "facility_name": "Baytown", "state": "TX", "latitude": 29.7, "longitude": -95.0, "naics_code": "324110", "parent_company": "EXXON MOBIL CORP (100%)"},
           {"facility_id": 2, "facility_name": "Plant Scherer", "state": "GA", "latitude": 33.0, "longitude": -83.8, "naics_code": "221112", "parent_company": "SOUTHERN CO (50%); OTHER POWER LLC (50%)"},
           {"facility_id": 3, "facility_name": "No emissions", "state": "OH", "parent_company": "X"}]
    emis = [{"facility_id": 1, "sector_id": 4, "co2e_emission": 1000.0}, {"facility_id": 1, "sector_id": 5, "co2e_emission": 500.0},
            {"facility_id": 2, "sector_id": 3, "co2e_emission": 8000.0}, {"facility_id": 9, "sector_id": 3, "co2e_emission": 1.0}]
    rows = B.compact(B.facility_rows(fac, emis))
    assert len(rows) == 2 and rows[0][7] == 1500 and rows[0][8] == {"4": 1000, "5": 500}
    assert B.sector_totals(rows) == {"4": 1000, "5": 500, "3": 8000}
    ct = B.company_totals(rows, B.matcher(MEMBERS))
    assert ct == {"XOM": [1500, 1], "SO": [4000, 1]}, ct
    ow = B.owner_totals(rows)
    assert ow["OTHER POWER LLC"] == 4000
    tab = B.company_table({2022: {"SO": [5000, 1]}, 2023: ct}, {t: (n, s) for t, n, s in MEMBERS}, 2023)
    assert tab[0][0] == "SO" and tab[0][4] == -20.0 and tab[1][4] is None


def t_suppliers_left_out():
    names = {3: "Power Plants", 10: "Petroleum Product Suppliers", 11: "Natural Gas and Natural Gas Liquids Suppliers", 13: "Injection of CO2", 4: "Refineries"}
    skip = B.supplier_ids(names)
    assert skip == {"10", "11", "13"}, skip
    rows = [[1, "Refinery", "TX", 0, 0, "", "VALERO ENERGY CORP (100%)", 5000, {"4": 1000, "10": 4000}]]
    assert B.sector_totals(rows, skip) == {"4": 1000}
    assert B.company_totals(rows, B.matcher([("VLO", "Valero Energy", "Energy")]), skip) == {"VLO": [1000, 1]}
    assert B.owner_totals(rows, skip) == {"VALERO ENERGY CORP": 1000}


def t_history_and_read():
    h = B.history({2010: {"3": 100.0}, 2023: {"3": 80.0}})
    assert h == [[2010, 100, None], [2023, 80, -20.0]]
    t = B.read_line({"history": [[2010, 3.0e9, None], [2023, 2.4e9, -3.1]], "companies": [["SO", "Southern Company", "U", 8.0e7]]})
    assert "2400 million tonnes" in t and "down 3.1%" in t and "20% below 2010" in t and "Southern Company (80 million tonnes)" in t, t


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
