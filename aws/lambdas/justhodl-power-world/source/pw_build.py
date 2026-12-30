"""Pure helpers for justhodl-power-world: Ember's electricity (monthly since 1998, yearly since 1985) and electric car sales
(monthly since 2005) by country, turned into the tables and series the page draws. No network, no AWS."""
from __future__ import annotations

FUELS = ["coal", "gas", "other fossil", "nuclear", "hydro", "wind", "solar", "bioenergy", "other renewables"]
FUEL_NAMES = ["Coal", "Gas", "Other fossil", "Nuclear", "Hydro", "Wind", "Solar", "Bioenergy", "Other renewables"]
WORLD = "World"


def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None


def r1(v, d=1):
    return None if v is None else round(v, d)


def gen_rows(reader, date_key):
    """{area: {date: {source: [twh, share, emissions, intensity, capacity]}}}, {area: meta}"""
    data, meta = {}, {}
    for x in reader:
        a = x.get("Area")
        d = x.get(date_key)
        if not a or not d:
            continue
        src = (x.get("Electricity source") or x.get("Variable") or "").strip().lower()
        if not src:
            continue
        if a not in meta:
            meta[a] = {"iso": x.get("ISO 3 code") or "", "type": x.get("Area type") or "", "region": x.get("Ember region") or x.get("Continent") or "",
                       "g20": x.get("G20 member") == "True", "oecd": x.get("OECD member") == "True", "eu": x.get("EU member") == "True"}
        data.setdefault(a, {}).setdefault(d, {})[src] = [num(x.get("Generation (TWh)")), num(x.get("Share of generation (%)")),
                                                         num(x.get("Emissions (MtCO2e)")), num(x.get("Emissions intensity (gCO2e/kWh)")),
                                                         num(x.get("Capacity (GW)"))]
    return data, meta


def g(cell, src, k=0):
    v = cell.get(src)
    return None if not v else v[k]


def total(cell):
    t = g(cell, "total generation")
    if t is None:
        parts = [g(cell, f) for f in FUELS]
        parts = [p for p in parts if p is not None]
        t = sum(parts) if parts else None
    return t


def demand(cell):
    d = g(cell, "demand")
    if d is None:
        t, ni = total(cell), g(cell, "net imports")
        d = None if t is None else t + (ni or 0)
    return d


def share(cell, src):
    t = total(cell)
    v = g(cell, src)
    if v is None and src == "wind and solar":
        a, b = g(cell, "wind"), g(cell, "solar")
        v = None if a is None and b is None else (a or 0) + (b or 0)
    if v is None and src == "clean":
        parts = [g(cell, f) for f in ("nuclear", "hydro", "wind", "solar", "bioenergy", "other renewables")]
        if any(p is not None for p in parts):
            v = sum(p or 0 for p in parts)
    if v is None or not t:
        return None
    return 100.0 * v / t


def emissions(cell):
    e = g(cell, "total generation", 2)
    if e is None:
        parts = [g(cell, f, 2) for f in FUELS]
        parts = [p for p in parts if p is not None]
        e = sum(parts) if parts else None
    return e


def shift_month(d, k):
    y, m = int(d[:4]), int(d[5:7])
    m += k
    while m <= 0:
        m += 12
        y -= 1
    while m > 12:
        m -= 12
        y += 1
    return "%04d-%02d-01" % (y, m)


def roll(cells, months, fn):
    vals = [fn(cells[d]) if d in cells else None for d in months]
    if not vals or any(v is None for v in vals):
        return None
    return sum(vals)


def roll_share(cells, months, src):
    tot = roll(cells, months, total)
    if not tot:
        return None
    vals = []
    for d in months:
        c = cells.get(d) or {}
        v = share(c, src)
        t = total(c)
        vals.append(None if v is None or t is None else v * t / 100.0)
    if any(v is None for v in vals):
        return None
    return 100.0 * sum(vals) / tot


def country_row(area, meta, cells):
    """12 months to the newest month with a full year behind it, against the 12 before"""
    dates = sorted(d for d, c in cells.items() if total(c) is not None)
    if len(dates) < 12:
        return None
    end = dates[-1]
    now = [shift_month(end, -k) for k in range(11, -1, -1)]
    before = [shift_month(d, -12) for d in now]
    t_now, t_before = roll(cells, now, total), roll(cells, before, total)
    if t_now is None:
        return None
    d_now, d_before = roll(cells, now, demand), roll(cells, before, demand)
    e_now = roll(cells, now, emissions)
    ws_now, ws_before = roll_share(cells, now, "wind and solar"), roll_share(cells, before, "wind and solar")
    coal_now, coal_before = roll_share(cells, now, "coal"), roll_share(cells, before, "coal")
    return [area, meta.get("iso", ""), meta.get("region", ""), end[:7], r1(t_now), r1(d_now),
            r1(100.0 * (d_now / d_before - 1)) if d_now and d_before else None,
            r1(roll_share(cells, now, "clean")), r1(coal_now), r1(roll_share(cells, now, "gas")), r1(roll_share(cells, now, "nuclear")),
            r1(ws_now), r1(ws_now - ws_before) if ws_now is not None and ws_before is not None else None,
            r1(coal_now - coal_before) if coal_now is not None and coal_before is not None else None,
            round(1000.0 * e_now / t_now) if e_now is not None and t_now else None, 1 if meta.get("g20") else 0]


COUNTRY_COLS = ["area", "iso", "region", "latest", "twh_12m", "demand_12m", "demand_chg_pct", "clean_pct", "coal_pct", "gas_pct", "nuclear_pct",
                "wind_solar_pct", "wind_solar_chg_pts", "coal_chg_pts", "g_per_kwh", "g20"]


def countries(data, meta):
    rows = []
    for a, cells in data.items():
        if meta.get(a, {}).get("type") != "Country or economy" and a != WORLD:
            continue
        r = country_row(a, meta.get(a, {}), cells)
        if r:
            rows.append(r)
    rows.sort(key=lambda r: (r[0] != WORLD, -(r[4] or 0)))
    return rows


def monthly_series(cells):
    out = []
    for d in sorted(cells):
        c = cells[d]
        t = total(c)
        if t is None:
            continue
        out.append([d[:7], r1(t, 2), r1(demand(c), 2), r1(share(c, "clean")), r1(share(c, "coal")), r1(share(c, "gas")),
                    r1(share(c, "wind and solar")), r1(g(c, "solar"), 2), r1(g(c, "wind"), 2)])
    return out


MONTHLY_COLS = ["month", "twh", "demand_twh", "clean_pct", "coal_pct", "gas_pct", "wind_solar_pct", "solar_twh", "wind_twh"]


def yearly_series(cells):
    out = []
    for y in sorted(cells):
        c = cells[y]
        t = total(c)
        if t is None:
            continue
        e = emissions(c)
        out.append([int(y), r1(t), r1(demand(c))] + [r1(share(c, f)) for f in ("coal", "gas", "nuclear", "hydro", "wind", "solar")] +
                   [r1(share(c, "clean")), round(1000.0 * e / t) if e is not None and t else None,
                    r1(g(c, "solar", 4)), r1(g(c, "wind", 4)), r1(g(c, "coal", 4))])
    return out


YEARLY_COLS = ["year", "twh", "demand_twh", "coal_pct", "gas_pct", "nuclear_pct", "hydro_pct", "wind_pct", "solar_pct", "clean_pct", "g_per_kwh",
               "solar_gw", "wind_gw", "coal_gw"]


def fuel_mix(cells):
    """world (or any area) generation by fuel each year, TWh"""
    out = []
    for y in sorted(cells):
        c = cells[y]
        if total(c) is None:
            continue
        out.append([int(y)] + [r1(g(c, f)) for f in FUELS])
    return out


# electric cars

EV = "electric vehicle (bev+phev)"
ALL = "all drivetrains"
BEV = "battery electric"


def ev_rows(reader):
    data, meta = {}, {}
    for x in reader:
        a, d = x.get("Area"), x.get("Date")
        if not a or not d or (x.get("Data frequency") or "Monthly") != "Monthly":
            continue
        dt = (x.get("Drivetrain") or "").strip().lower()
        if dt not in (EV, ALL, BEV, "plug-in hybrid"):
            continue
        meta.setdefault(a, {"iso": x.get("ISO 3 code") or "", "type": x.get("Area type") or "", "region": x.get("Ember region") or ""})
        data.setdefault(a, {}).setdefault(d, {})[dt] = [num(x.get("Registrations")), num(x.get("Share of registrations (%)")),
                                                         num(x.get("Rolling 12-month registrations")), num(x.get("Rolling 12-month share of registrations (%)"))]
    return data, meta


def ev_get(cells, d, dt, k):
    v = (cells.get(d) or {}).get(dt)
    return None if not v else v[k]


def ev_table(data, meta, fleet):
    rows = []
    for a, cells in data.items():
        ds = sorted(d for d in cells if ev_get(cells, d, EV, 0) is not None)
        if not ds:
            continue
        end = ds[-1]
        ago = shift_month(end, -12)
        r12 = ev_get(cells, end, EV, 2)
        s12 = ev_get(cells, end, EV, 3)
        s12_ago = ev_get(cells, ago, EV, 3)
        all12, all12_ago = ev_get(cells, end, ALL, 2), ev_get(cells, ago, ALL, 2)
        r12_ago = ev_get(cells, ago, EV, 2)
        bev12 = ev_get(cells, end, BEV, 2)
        f = fleet.get(a) or {}
        rows.append([a, meta.get(a, {}).get("iso", ""), end[:7], ev_get(cells, end, EV, 1), r12, r1(s12), r1(s12 - s12_ago) if s12 is not None and s12_ago is not None else None,
                     r1(100.0 * (r12 / r12_ago - 1)) if r12 and r12_ago else None, r1(100.0 * bev12 / r12) if bev12 and r12 else None,
                     all12, r1(100.0 * (all12 / all12_ago - 1)) if all12 and all12_ago else None, f.get("fleet"), f.get("oil_kboe")])
    rows.sort(key=lambda r: (r[0] != WORLD, -(r[4] or 0)))
    return rows


EV_COLS = ["area", "iso", "latest", "share_month_pct", "ev_12m", "share_12m_pct", "share_chg_pts", "ev_12m_chg_pct", "battery_share_pct",
           "cars_12m", "cars_12m_chg_pct", "ev_fleet", "oil_displaced_kboe_yr"]


def ev_series(cells):
    out = []
    for d in sorted(cells):
        ev = ev_get(cells, d, EV, 0)
        if ev is None:
            continue
        out.append([d[:7], ev, r1(ev_get(cells, d, EV, 1)), r1(ev_get(cells, d, EV, 3)), ev_get(cells, d, BEV, 0), ev_get(cells, d, ALL, 0)])
    return out


EV_SERIES_COLS = ["month", "ev", "share_pct", "share_12m_pct", "battery", "all_cars"]


def fleet_rows(reader):
    out = {}
    for x in reader:
        a = x.get("Area")
        if a:
            out[a] = {"fleet": num(x.get("EV fleet (vehicles)")), "oil_kboe": num(x.get("Oil displaced (thousand barrels of oil equivalent per year)")),
                      "gwh": num(x.get("EV fleet electricity demand (GWh per year)")), "usd_m": num(x.get("Value of oil displaced (USD million per year)")),
                      "as_of": x.get("Latest available date")}
    return out


def read_line(doc):
    w = next((r for r in doc.get("countries") or [] if r[0] == WORLD), None)
    us = next((r for r in doc.get("countries") or [] if r[0] == "United States"), None)
    e = next((r for r in doc.get("ev") or [] if r[0] == WORLD), None)
    parts = []
    if w:
        parts.append("The world made %s TWh of electricity in the 12 months to %s, %s%% from clean sources, wind and solar %s%% (%s points on a year)." % (
            "{:,.0f}".format(w[4]), w[3], w[7], w[11], ("+" if (w[12] or 0) >= 0 else "") + str(w[12])))
    if us and us[6] is not None:
        parts.append("US demand %s %.1f%% on a year." % ("rose" if us[6] >= 0 else "fell", abs(us[6])))
    if e and e[5] is not None:
        parts.append("Electric cars were %s%% of new cars sold in the tracked countries over 12 months (%s points on a year)." % (
            e[5], ("+" if (e[6] or 0) >= 0 else "") + str(e[6])))
    return " ".join(parts)
