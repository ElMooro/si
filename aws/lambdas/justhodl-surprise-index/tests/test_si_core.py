"""Unit tests for the economic surprise index (no network)."""
from datetime import date, timedelta
import random

import si_core as S
import lambda_function as L


def cal(n_months=30, seed=7):
    """A made-up calendar shaped like FMP's rows: US payrolls (beats in the last quarter), US unemployment rate
    (lower than expected in the last quarter), US CPI, euro area PMI, plus rows that must be left out."""
    rnd = random.Random(seed)
    rows = []
    d0 = date(2016, 1, 8)
    for i in range(n_months):
        d = d0 + timedelta(days=30 * i)
        late = i >= n_months - 3
        mon = d.strftime("%b")
        rows.append({"date": "%s 13:30:00" % d, "country": "US", "event": "Non Farm Payrolls (%s)" % mon,
                     "actual": 180 + (60 if late else rnd.gauss(0, 40)), "estimate": 180, "previous": 170, "impact": "High", "unit": "K"})
        rows.append({"date": "%s 13:30:00" % d, "country": "US", "event": "Unemployment Rate (%s)" % mon,
                     "actual": 4.0 + (-0.2 if late else rnd.gauss(0, 0.1)), "estimate": 4.0, "previous": 4.0, "impact": "High", "unit": "%"})
        for j in range(4):
            dd = d + timedelta(days=2 + j * 6)
            rows.append({"date": "%s 15:00:00" % dd, "country": "US", "event": "Business Survey %d (%s)" % (j, mon),
                         "actual": 50 + (3 if late else rnd.gauss(0, 2)), "estimate": 50, "impact": "Medium"})
        rows.append({"date": "%s 13:30:00" % (d + timedelta(days=5)), "country": "US", "event": "Inflation Rate YoY (%s)" % mon,
                     "actual": 3.0 + rnd.gauss(0, 0.1), "estimate": 3.0, "impact": "High", "unit": "%"})
        rows.append({"date": "%s 09:00:00" % (d + timedelta(days=1)), "country": "EU", "event": "HCOB Manufacturing PMI (%s)" % mon,
                     "actual": 50 + rnd.gauss(0, 1), "estimate": 50, "impact": "Medium"})
        rows.append({"date": "%s 15:30:00" % d, "country": "US", "event": "EIA Crude Oil Stocks Change (Jan/02)",
                     "actual": 5, "estimate": -1, "impact": "Medium"})
        rows.append({"date": "%s 17:00:00" % d, "country": "US", "event": "10-Year Note Auction", "actual": 4.1, "estimate": None})
    return rows


def test_series_name_and_kind():
    assert S.series_name("Retail Sales MoM (Nov)") == "Retail Sales MoM"
    assert S.series_name("Initial Jobless Claims (Dec/06)") == "Initial Jobless Claims"
    assert S.kind_of("Core Inflation Rate YoY") == "inflation"
    assert S.kind_of("EIA Crude Oil Stocks Change") is None
    assert S.kind_of("Fed Interest Rate Decision") is None
    assert S.kind_of("ISM Manufacturing PMI") == "growth"
    assert S.family_of("Non Farm Payrolls") == "Labor"
    assert S.family_of("Building Permits") == "Housing"


def test_releases_skip_and_dedupe():
    rows = cal(3)
    rows.append(dict(rows[0]))
    rel = S.releases(rows)
    names = {r["s"] for r in rel}
    assert "EIA Crude Oil Stocks Change" not in names and "10-Year Note Auction" not in names
    assert sum(1 for r in rel if r["s"] == "Non Farm Payrolls" and r["d"] == rel[0]["d"]) == 1
    assert rel == sorted(rel, key=lambda x: (x["d"], x["t"], x["c"], x["s"]))


def test_score_needs_history_and_signs_lower_better():
    rel = S.score(S.releases(cal(30)))
    pay = [r for r in rel if r["s"] == "Non Farm Payrolls"]
    assert all(r["z"] is None for r in pay[:S.MIN_PRIOR])
    assert pay[-1]["z"] > 0
    un = [r for r in rel if r["s"] == "Unemployment Rate"]
    assert un[-1]["z"] > 0, "a lower unemployment rate than expected is a beat"
    assert all(abs(r["z"]) <= S.CLIP for r in rel if r["z"] is not None)


def test_index_and_weekly_lines():
    rel = S.score(S.releases(cal(30)))
    last = S.to_day(rel[-1]["d"])
    v, n = S.index_at(rel, last, "US")
    assert n >= S.MIN_RELEASES and v > S.BAND
    assert S.band(v) == "Beating"
    h = S.weekly(rel, date(2016, 7, 1), last, ["US", "EU"])
    g = h["US"]["growth"]
    assert g[-1][0] == last.isoformat()
    assert S.ago(g, 0) == v
    assert h["EU"]["growth"][-1][1] is None or isinstance(h["EU"]["growth"][-1][1], float)


def test_world_line_needs_enough_weight():
    hist = {"US": {"growth": [["2024-01-05", 10.0], ["2024-01-12", None]]},
            "CN": {"growth": [["2024-01-05", 30.0], ["2024-01-12", 5.0]]}}
    w = S.world_line(hist)
    assert w[0] == ["2024-01-05", round((25 * 10 + 18 * 30) / 43, 1)]
    assert w[1] == ["2024-01-12", None], "China alone is under the weight floor"


def test_test_us_shapes():
    days = S.fridays(date(2016, 1, 1), date(2020, 12, 31))
    line = [[d.isoformat(), 40.0 * ((i // 20) % 2 * 2 - 1)] for i, d in enumerate(days)]
    spx = [[d.isoformat(), 100 + i] for i, d in enumerate(days)]
    ten = [[d.isoformat(), 2.0 + 0.01 * i] for i, d in enumerate(days)]
    t = S.test_us(line, spx, ten)
    assert [b["range"][:7] for b in t["spx_next_13w"]["buckets"]] == ["Missing", "In line", "Beating"]
    assert t["spx_next_13w"]["buckets"][1]["weeks"] == 0
    assert t["spx_next_13w"]["buckets"][0]["up_share"] == 100
    assert t["mean_reversion"]["weeks"] > 20


def test_build_document():
    rows = cal(40)
    today = S.to_day(max(r["date"] for r in rows))
    L.MIN_COUNTRY_RELEASES = 5
    L.LINE_START = date(2016, 7, 1)
    doc = L.build(rows, today, spx=[], ten=[])
    assert doc["board"][0]["code"] == "US" and doc["board"][1]["code"] == "WORLD"
    assert doc["head"]["us_band"] == "Beating"
    assert len(doc["history"]["days"]) == len(doc["history"]["series"]["US"]["g"])
    assert "i" in doc["history"]["series"]["US"]
    assert doc["recent"] and doc["recent"][0]["d"] >= doc["recent"][-1]["d"]
    assert doc["movers"]["us"]["beats"]
    assert any(f["family"] == "Labor" for f in doc["families_us"])
    import json
    json.dumps(doc, allow_nan=False)


def test_econ_cal_files_from_bank_rows():
    import econ_cal as EC
    rows = [{"date": "2026-0%d-15 02:00:00" % m, "country": "TW", "event": "Balance of Trade (%s)" % mon, "actual": 10.0 + m}
            for m, mon in ((1, "Dec"), (2, "Jan"), (3, "Feb"), (4, "Mar"), (5, "Apr"))]
    rows.append({"date": "2026-05-20", "country": "TW", "event": "Exports YoY (Apr)", "actual": 3.0})
    rows.append({"date": "2026-05-21", "country": "TW", "event": "Balance of Trade (Apr)", "actual": None})
    m = {"ECONOMICS:TWBOT": {"cc": "TW", "event": "Balance of Trade", "scale": 1e9, "why": "test"},
         "ECONOMICS:TWX": {"cc": "TW", "event": "Exports YoY", "why": "too short"}}
    files, summary = EC.build_files(rows, m, names={"TW": "Taiwan"}, as_of="2026-05-31")
    assert [k for k, _ in files] == ["data/warm/free-lanes/econ-calendar/ECONOMICS__TWBOT.json"]
    doc = files[0][1]
    assert doc["obs"][0] == ["2026-01-15", 11e9] and doc["obs"][-1] == ["2026-05-15", 15e9]
    assert doc["name"] == "Taiwan Balance of Trade"
    assert summary["written"] == 1 and summary["ids"]["ECONOMICS:TWBOT"]["n"] == 5


def test_econ_cal_map_loads_and_keys_are_economics_ids():
    import econ_cal as EC
    m = EC.load_map()
    assert len(m) >= 150
    assert all(k.startswith("ECONOMICS:") and v["cc"] and v["event"] for k, v in m.items())
    assert EC.event_key("Retail Sales YoY (Oct)") == "Retail Sales YoY"
    assert EC.event_key("Fixed Asset Investment (YTD) YoY (Nov)") == "Fixed Asset Investment (YTD) YoY"


def test_us_history_keeps_each_release_once_with_and_without_a_forecast():
    rows = cal(6) + [{"date": "2016-01-08 13:30:00", "country": "US", "event": "Unemployment Rate (Jan)", "actual": 4.4, "estimate": None, "previous": 4.5},
                     {"date": "2016-03-08 13:30:00", "country": "US", "event": "Once Only", "actual": 1}, {"date": "2016-04-01", "country": "US", "event": "Unemployment Rate (Apr)", "actual": None}]
    past = L.us_history(rows)
    assert "Once Only" not in past and "HCOB Manufacturing PMI" not in past
    u = past["Unemployment Rate"]
    assert len(u) == 6 and u[0] == ["2016-01-08", 4.4, None, 4.5] and [x[0] for x in u] == sorted(x[0] for x in u)
