"""tests for em_build and em_geo (pure)"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import em_build as B  # noqa: E402

ROWS = [
    {"plantid": "1", "plantName": "Big Gas", "stateid": "TX", "status": "OP", "energy_source_code": "NG", "nameplate-capacity-mw": "500", "latitude": "30", "longitude": "-97", "operating-year-month": "2026-03"},
    {"plantid": "1", "plantName": "Big Gas", "stateid": "TX", "status": "OP", "energy_source_code": "SUN", "nameplate-capacity-mw": "100", "latitude": "30", "longitude": "-97", "operating-year-month": "2010-01"},
    {"plantid": "2", "plantName": "Old Coal", "stateid": "WV", "status": "SB", "energy_source_code": "BIT", "nameplate-capacity-mw": "800", "latitude": "39", "longitude": "-80", "planned-retirement-year-month": "2027-06"},
    {"plantid": "3", "plantName": "Planned Wind", "stateid": "IA", "status": "U", "energy_source_code": "WND", "nameplate-capacity-mw": "300", "operating-year-month": "2027-09"},
    {"plantid": "4", "plantName": "Gone", "stateid": "CA", "status": "RE", "energy_source_code": "NG", "nameplate-capacity-mw": "50"},
    {"plantid": "5", "plantName": "Island", "stateid": "HI", "status": "OP", "energy_source_code": "DFO", "nameplate-capacity-mw": "40", "latitude": "21", "longitude": "-157"},
]


class Frame:
    def xy(self, lon, lat):
        return (lon + 130) * 10, (50 - lat) * 10


def t_plants_and_fuel():
    pm = B.plants(ROWS)
    assert set(pm) == {"1", "2", "5"}, pm.keys()
    assert pm["1"]["mw"] == 600 and pm["1"]["fuel"] == "gas" and pm["2"]["retire_first"] == "2027-06"
    assert B.by_fuel(ROWS) == {"gas": 500, "solar": 100, "coal": 800, "oil": 40}


def t_flows_planned_states():
    add, ret = B.flows(ROWS, "2026-11")
    assert add == {"gas": 500} and ret == {"coal": 800}, (add, ret)
    assert B.planned(ROWS, "2026-11") == {"wind": 300}
    st = B.states(B.plants(ROWS))
    assert st[0][0] == "WV" and st[0][2] == 800 and st[1][3] == {"gas": 83.3, "solar": 16.7}


def t_points_history_read():
    pts = B.map_points(B.plants(ROWS), Frame())
    assert [p[6] for p in pts] == ["2", "1"], pts            # Hawaii left off the lower-48 map, biggest first
    h = B.history_rows({"2024-12": {"gas": 10, "coal": 5}, "2025-12": {"gas": 12}})
    assert h[0][:4] == ["2024-12", 15, 10, 5] and h[1][1] == 12
    doc = {"total_mw": 1440, "by_fuel": B.by_fuel(ROWS), "added_12m": {"gas": 500}, "retiring_24m": {"coal": 800}}
    t = B.read_line(doc)
    assert "1 GW of capacity" in t and "0.5 GW started" in t and "0.8 GW is planned to retire" in t, t


def t_geo():
    r = subprocess.run([sys.executable, os.path.join(HERE, "geo_test.py")], capture_output=True, text=True)
    assert r.returncode == 0 and "geo ok" in r.stdout, r.stdout + r.stderr


import er_build as R  # noqa: E402

TABLE = [["Refinery Capacity Report"], [],
         ["SURVEY", "PERIOD", "COMPANY_NAME", "STATE", "SITE", "PADD", "PRODUCT", "SUPPLY", "QUANTITY"],
         ["820", "2601", "VALERO REFINING CO TEXAS LP", "Texas", "PORT ARTHUR", "3", "TOTAL OPERABLE CAPACITY", "Atmospheric Crude Distillation", "435000"],
         ["820", "2601", "VALERO REFINING CO TEXAS LP", "Texas", "PORT ARTHUR", "3", "TOTAL OPERABLE CAPACITY", "Atmospheric Crude Distillation", "460000"],
         ["820", "2601", "VALERO REFINING CO TEXAS LP", "Texas", "PORT ARTHUR", "3", "OPERATING CAPACITY", "Atmospheric Crude Distillation", "435000"],
         ["820", "2601", "VALERO REFINING CO TEXAS LP", "Texas", "PORT ARTHUR", "3", "CAT CRACKING: FRESH FEED", "Downstream Charge Capacity", "90000"],
         ["820", "2601", "SMALL REFINING INC", "Wyoming", "ST. CLAIR", "4", "TOTAL OPERABLE CAPACITY", "Atmospheric Crude Distillation", "12000"],
         ["820", "2601", "SMALL REFINING INC", "Wyoming", "ST. CLAIR", "4", "IDLE CAPACITY", "Atmospheric Crude Distillation", "12000"],
         ["820", "2601", "PAR HAWAII REFINING LLC", "Hawaii", "KAPOLEI", "5", "TOTAL OPERABLE CAPACITY", "Atmospheric Crude Distillation", "94000"]]
GAZ = "USPS\tGEOID\tANSICODE\tNAME\tLSAD\tFUNCSTAT\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\tINTPTLAT\tINTPTLONG   \nTX\t1\t1\tPort Arthur city\t25\tA\t1\t1\t1\t1\t29.88\t-93.94   \nWY\t2\t2\tSaint Clair town\t43\tA\t1\t1\t1\t1\t42.0\t-107.0\n"


def t_refineries():
    refs = R.refineries(TABLE)
    assert len(refs) == 3, refs
    pa = refs["VALERO REFINING CO TEXAS LP|TX|PORT ARTHUR"]
    assert pa["total"] == 435000 and pa["operating"] == 435000 and pa["padd"] == "3"      # per calendar day = the smaller figure
    rows = R.compact(refs)
    assert rows[0][2] == "PORT ARTHUR" and rows[-1][6] == 12000
    places = R.gazetteer(GAZ)
    assert places["TX|PORT ARTHUR"] == [29.88, -93.94] and R.locate("WY", "ST. CLAIR", places) == [42.0, -107.0]
    assert R.locate("TX", "PORT ARTHUR WEST", places) == [29.88, -93.94] and R.locate("TX", "NOWHERE", places) is None
    assert R.ticker_of("TESORO REFINING & MARKETING CO", {"MPC"} | {str(i) for i in range(450)}) == "MPC"
    assert R.ticker_of("EXXONMOBIL REFINING", set()) == "XOM" and R.ticker_of("EXXONMOBIL REFINING", {str(i) for i in range(450)}) == ""
    pts, miss = R.points(rows, places, Frame(), {"VLO"})
    assert len(pts) == 2 and pts[0][6] == "VLO" and pts[0][3] == "Valero Refining Texas" and miss == [], (pts, miss)   # Hawaii off the map
    co = R.by_company(rows, {"VLO"})
    assert co[0] == ["Valero", "VLO", 1, 435000], co
    assert R.by_padd(rows)[0][:3] == ["3", "Gulf Coast", 1]
    old = rows + [["GONE OIL CO", "CA", "BAKERSFIELD", "5", "", 66000, 66000, 0][:4] + [66000, 66000, 0]]
    ch = R.changes(rows, old)
    assert ch["closed"][0][2] == "BAKERSFIELD" and ch["opened"] == []
    h = R.history({"2025": old, "2026": rows})
    assert h[1][:3] == [2026, 3, 541000] and h[1][4] == -66000
    ref = {"count": 3, "total_bpd": 541000, "year": 2026, "history": h, "changes": ch}
    t = R.read_line(ref)
    assert "3 US refineries can run 0.54 million barrels" in t and "-66 thousand" in t and "Bakersfield (CA)" in t, t


import eg_build as GB  # noqa: E402

LNG = [["Existing, under construction"], ["Project name ", "Train", "Baseload nameplate capacity ", None, "Peak", None, "Project status", "In-service date", "Commercial date", "Location (U.S. state)"],
       [None, None, "Bcf/d", "Mtpa", "Bcf/d", "Mtpa"],
       ["Sabine Pass", "Train 1", 0.59, 4.5, 0.76, 5.8, "Commercial operation", 42401.0, 42491.0, "LA"],
       [None, "Train 2", 0.59, 4.5, 0.76, 5.8, "Commercial operation", 42583.0, 42644.0, "LA"],
       ["Corpus Christi Stage 3", "Train 1", 0.2, 1.5, 0.25, 1.9, "Under construction", 46300.0, None, "TX"]]
PIPE = [["Pipeline State-to-State Capacity"], ["year", "Pipeline", "Region From", "Region To", "State From", "County From", "State To", "County To", "Capacity (mmcfd)"],
        [2024.0, "A", "x", "y", "Texas", "c", "Louisiana", "c", 1000.0], [2024.0, "B", "x", "y", "Texas", "c", "Louisiana", "c", 500.0],
        [2025.0, "A", "x", "y", "Texas", "c", "Louisiana", "c", 1200.0], [2025.0, "C", "x", "y", "Texas", "c", "Texas", "c", 900.0]]


def t_gas():
    tr = GB.lng_trains(LNG)
    assert [t["project"] for t in tr] == ["Sabine Pass", "Sabine Pass", "Corpus Christi Stage 3"] and tr[0]["start"] == "2016-02", tr
    pl = GB.plants(tr)
    assert pl[0]["project"] == "Sabine Pass" and pl[0]["operating_bcfd"] == 1.18 and pl[1]["building_bcfd"] == 0.2, pl
    cy = GB.capacity_years(tr, __import__("datetime").date(2026, 12, 30))
    assert cy[0] == [2016, 1.18, 1.18, 0.0] and [r for r in cy if r[3]][0][0] == 2026, cy
    places = {"LA|JOHNSON BAYOU": [29.75, -93.6], "TX|CORPUS CHRISTI": [27.8, -97.4]}
    pts = GB.plant_points(pl, places, Frame())
    assert len(pts) == 2 and pts[0][3] == "Sabine Pass"
    pp = GB.pipes(PIPE)
    assert pp[2024][("TX", "LA")] == 1500 and ("TX", "TX") not in pp[2025]
    assert GB.pipe_years(pp) == [[2024, 1500, 1, None], [2025, 1200, 1, -300]]
    links = GB.pipe_links(pp, {"TX": (1, 2), "LA": (3, 4)})
    assert links == [[1, 2, 3, 4, 1200, "TX", "LA"]]
    assert GB.state_flows(pp)[0] == ["TX", 0, 1200, -1200]
    rows = [{"period": "2026-08", "duoarea": "NUS-Z00", "units": "MMCF", "value": "450000"}, {"period": "2026-08", "duoarea": "NUS-NJA", "area-name": "JPN", "units": "MMCF", "value": "50000"}, {"period": "2026-08", "duoarea": "NUS-NA", "area-name": "NA", "units": "MMCF", "value": "450000"},
            {"period": "2026-08", "duoarea": "NUS-NJA", "area-name": "JPN", "units": "$/MCF", "value": "9"}]
    m, c = GB.exports(rows)
    assert m == [["2026-08", 450.0]] and c == [["Japan", 50.0]]
    g = {"operating_bcfd": 1.18, "building_bcfd": 0.2, "exports_months": m, "pipe_years": GB.pipe_years(pp)}
    t = GB.read_line(g)
    assert "1.2 billion cubic feet of gas a day" in t and "0.2 more are being built" in t and "in 2025 (2 in 2024)" in t, t


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
