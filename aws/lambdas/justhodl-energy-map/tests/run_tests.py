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


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("t_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
