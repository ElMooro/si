"""tests for pw_build (pure)"""
import csv
import io
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import pw_build as B  # noqa: E402

HEAD = "Area,ISO 3 code,Date,Area type,Electricity source,Is aggregated source,Generation (TWh),Share of generation (%),Emissions (MtCO2e),Emissions intensity (gCO2e/kWh),Ember region,G20 member\n"


def months(y0, n):
    out, y, m = [], y0, 1
    for _ in range(n):
        out.append("%04d-%02d-01" % (y, m))
        m += 1
        if m > 12:
            m, y = 1, y + 1
    return out


def monthly_csv():
    lines = [HEAD]
    for i, d in enumerate(months(2023, 24)):
        yr2 = i >= 12
        coal, gas, wind, solar, nuc = (5.0 if not yr2 else 4.0), 3.0, (1.0 if not yr2 else 1.5), (1.0 if not yr2 else 1.5), 2.0
        tot = coal + gas + wind + solar + nuc
        for a, iso, typ in (("World", "", "Region"), ("Testland", "TST", "Country or economy")):
            k = 1 if a == "Testland" else 10
            rows = [("Coal", coal), ("Gas", gas), ("Wind", wind), ("Solar", solar), ("Nuclear", nuc), ("Total Generation", tot), ("Demand", tot + (0.5 if yr2 else 0.0)),
                    ("Clean", wind + solar + nuc), ("Wind and Solar", wind + solar)]
            for src, v in rows:
                em = {"Coal": 0.9 * coal, "Gas": 0.4 * gas}.get(src, 0.0)
                if src == "Total Generation":
                    em = 0.9 * coal + 0.4 * gas
                lines.append("%s,%s,%s,%s,%s,False,%.3f,%.3f,%.4f,,Asia,True\n" % (a, iso, d, typ, src, v * k, 100.0 * v / tot, em * k))
    return "".join(lines)


def t_country_row():
    data, meta = B.gen_rows(csv.DictReader(io.StringIO(monthly_csv())), "Date")
    assert meta["Testland"]["iso"] == "TST" and meta["Testland"]["g20"]
    rows = B.countries(data, meta)
    assert [r[0] for r in rows] == ["World", "Testland"], rows
    r = dict(zip(B.COUNTRY_COLS, rows[1]))
    assert r["latest"] == "2024-12" and abs(r["twh_12m"] - 12 * 12.0) < 0.2, r
    assert abs(r["demand_chg_pct"] - 100 * (12.5 / 12.0 - 1)) < 0.1, r    # demand 12.5 a month now against 12 the year before
    assert abs(r["wind_solar_pct"] - 25.0) < 0.1 and abs(r["wind_solar_chg_pts"] - (25.0 - 2 / 12 * 100)) < 0.2, r
    assert abs(r["coal_pct"] - 4 / 12 * 100) < 0.1 and r["coal_chg_pts"] < 0, r
    assert r["g_per_kwh"] == round(1000 * (0.9 * 4 + 0.4 * 3) / 12), r


def t_partial_year_has_no_row():
    data, meta = B.gen_rows(csv.DictReader(io.StringIO(monthly_csv())), "Date")
    cells = {d: c for d, c in data["Testland"].items() if d >= "2024-03-01"}
    assert B.country_row("Testland", meta["Testland"], cells) is None or B.country_row("Testland", meta["Testland"], cells)[6] is None


def t_series_and_yearly():
    data, meta = B.gen_rows(csv.DictReader(io.StringIO(monthly_csv())), "Date")
    s = B.monthly_series(data["World"])
    assert len(s) == 24 and s[0][0] == "2023-01" and abs(s[0][6] - 2 / 12 * 100) < 0.1
    yhead = "Area,ISO 3 code,Year,Area type,Electricity source,Generation (TWh),Share of generation (%),Capacity (GW),Emissions (MtCO2e)\n"
    ytxt = yhead + "World,,1996,Region,Coal,5000,40,1000,4500\nWorld,,1996,Region,Solar,1,0.008,0.5,0\nWorld,,1996,Region,Total Generation,12500,100,,6000\n"
    yd, ym = B.gen_rows(csv.DictReader(io.StringIO(ytxt)), "Year")
    y = dict(zip(B.YEARLY_COLS, B.yearly_series(yd["World"])[0]))
    assert y["year"] == 1996 and y["coal_pct"] == 40.0 and y["coal_gw"] == 1000 and y["g_per_kwh"] == 480, y
    assert B.fuel_mix(yd["World"])[0][:2] == [1996, 5000.0]


def t_cars():
    head = "Area,ISO 3 code,Area type,Date,Data frequency,Drivetrain,Registrations,Share of registrations (%),Rolling 12-month registrations,Rolling 12-month share of registrations (%),Ember region\n"
    lines = [head]
    for d, ev, allc, s12, r12, a12 in (("2025-10-01", 100, 1000, 9.0, 1100, 12000), ("2026-10-01", 200, 1000, 15.0, 1800, 12000)):
        lines.append("Testland,TST,Country or economy,%s,Monthly,Electric vehicle (BEV+PHEV),%d,%.1f,%d,%.1f,Asia\n" % (d, ev, 100.0 * ev / allc, r12, s12))
        lines.append("Testland,TST,Country or economy,%s,Monthly,All drivetrains,%d,100,%d,100,Asia\n" % (d, allc, a12))
        lines.append("Testland,TST,Country or economy,%s,Monthly,Battery electric,%d,%.1f,%d,%.1f,Asia\n" % (d, ev // 2, 50.0 * ev / allc, r12 // 2, s12 / 2))
        lines.append("Testland,TST,Country or economy,%s,Yearly,Electric vehicle (BEV+PHEV),1,1,1,1,Asia\n" % d)
    data, meta = B.ev_rows(csv.DictReader(io.StringIO("".join(lines))))
    fleet = B.fleet_rows(csv.DictReader(io.StringIO("Area,EV fleet (vehicles),Oil displaced (thousand barrels of oil equivalent per year)\nTestland,5000,12.5\n")))
    r = dict(zip(B.EV_COLS, B.ev_table(data, meta, fleet)[0]))
    assert r["latest"] == "2026-10" and r["ev_12m"] == 1800 and r["share_12m_pct"] == 15.0 and r["share_chg_pts"] == 6.0, r
    assert r["ev_12m_chg_pct"] == round(100 * (1800 / 1100 - 1), 1) and r["battery_share_pct"] == 50.0 and r["ev_fleet"] == 5000, r
    s = B.ev_series(data["Testland"])
    assert len(s) == 2 and s[1][:2] == ["2026-10", 200.0] and s[1][4] == 100.0


def t_read_line():
    doc = {"countries": [["World", "", "", "2026-11", 31000.0, 31200, 3.1, 41.2, 34.0, 22.0, 9.0, 17.5, 2.1, -0.8, 470, 0],
                         ["United States", "USA", "", "2026-10", 4400.0, 4500, 2.4, 41.0, 15.0, 41.0, 18.0, 18.0, 1.5, 0.5, 360, 1]],
           "ev": [["World", "", "2026-11", 25.0, 2e7, 22.4, 3.1, 25.0, 65.0, 9e7, 1.0, None, None]]}
    t = B.read_line(doc)
    assert "31,000 TWh" in t and "rose 2.4%" in t and "22.4% of new cars" in t and "+3.1 points" in t, t


TESTS = [t_country_row, t_partial_year_has_no_row, t_series_and_yearly, t_cars, t_read_line]
if __name__ == "__main__":
    for t in TESTS:
        t()
    print("ok %d tests" % len(TESTS))
