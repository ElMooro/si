"""JPLG source/unit regression fixtures. AST loading prevents cloud imports."""
import ast
from datetime import date, datetime, timezone, timedelta
import json
import math
from pathlib import Path
import re
import types
import urllib.request
import sys
import io
import gzip
import hashlib

SOURCE = Path(__file__).parents[1] / "source" / "lambda_function.py"
tree = ast.parse(SOURCE.read_text())
sys.path.insert(0, str(SOURCE.parents[3] / "shared"))
from macro_observations import (CURATED_YOY, PUBLISHED_CONTRACT, PUBLISHED_YOY, YOY_CONTRACT, calendar_yoy,
                                published_yoy, valid_yoy_row)
sys.path.insert(0, str(SOURCE.parent))
import yearly_read
import yearly_rows
import yearly_web
import yield_rows
from evidence_store import capture, read_verified
FUNCTIONS = {"boj_yoy", "resolve_jplg_row", "_family_try", "resolve_curated_yoy_row", "resolve_published_yoy_row", "resolve_yearly_row", "yearly_hit", "carry_on", "fred_yoy", "_price_reading"}
NOW = datetime(2026, 9, 9, tzinfo=timezone.utc)
ALIAS = "boj:MD11:DLCLAADBLTTO|MD11:DLCLBADBLTTO"
CONTRACT = "boj-loan-growth-yoy.v1"


def scope():
    env = {"datetime": datetime, "timezone": timezone, "json": json, "math": math,
           "re": re, "JPLG_CONTRACT": CONTRACT, "ALIASES": {"JPLG": ALIAS},
           "CURATED_YOY": CURATED_YOY, "YOY_CONTRACT": YOY_CONTRACT,
           "calendar_yoy": calendar_yoy, "valid_yoy_row": valid_yoy_row, "published_yoy": published_yoy, "yearly_rows": yearly_rows, "_YEARLY": {"banks": None, "done": set()},
           "PUBLISHED_YOY": PUBLISHED_YOY, "PUBLISHED_CONTRACT": PUBLISHED_CONTRACT,
           "CARRY_DAYS": {"M": 130}, "capture": capture, "S3_BUCKET": "bucket"}
    selected = ast.Module(body=[node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in FUNCTIONS], type_ignores=[])
    exec(compile(selected, str(SOURCE), "exec"), env)
    return env


def observation(value=3.0):
    return {"value": value, "prev": 2.9, "chg_pct": 0.1, "asof": "boj:202608 YoY",
            "observation_date": "2026-08-01", "unit": "% YoY", "contract_version": CONTRACT}


def test_imf_family_level_cache_cannot_be_reused_as_yoy():
    env = scope()
    old = {"value": 3_000_000, "source": "imf:MFS_DC (family)", "adapter": "family:LG", "status": "LIVE", "fetched_at": NOW.isoformat()}
    called = []
    env["boj_yoy"] = lambda target: called.append(target) or observation()
    row = {"symbol": "JPLG"}
    env["resolve_jplg_row"](row, old, NOW)
    assert row["value"] == 3.0 and row["unit"] == "% YoY" and row["source"] == "bank-of-japan"
    assert row["contract_version"] == CONTRACT and row["cached"] is False and len(called) == 1
    assert env["_family_try"]({"symbol": "JPLG"}) is None


def test_failed_or_budgeted_official_resolution_never_falls_back_to_level():
    env = scope()
    env["boj_yoy"] = lambda target: None
    for allowed in (True, False):
        row = {"symbol": "JPLG"}
        env["resolve_jplg_row"](row, {"value": 3_000_000, "status": "LIVE"}, NOW, allow_fetch=allowed)
        assert row["value"] is None and row["status"] == "PENDING_RESOLUTION"


def test_only_versioned_fresh_yoy_cache_survives():
    env = scope()
    calls = []
    env["boj_yoy"] = lambda target: calls.append(target)
    cached = {**observation(), "source": "bank-of-japan", "resolved_via": ALIAS,
              "status": "LIVE", "fetched_at": NOW.isoformat()}
    row = {"symbol": "JPLG"}
    env["resolve_jplg_row"](row, cached, NOW)
    assert row["cached"] is True and row["value"] == 3.0 and not calls
    for bad in ({**cached, "contract_version": "old"}, {**cached, "observation_date": "2000-01-01"},
                {**cached, "value": float("nan")}, {**cached, "fetched_at": (NOW + timedelta(days=1)).isoformat()}):
        row = {"symbol": "JPLG"}
        env["resolve_jplg_row"](row, bad, NOW)
        assert row["value"] is None and row["cached"] is False


def test_boj_yoy_joins_calendar_months_even_if_provider_omits_a_month():
    env = scope()
    dates = ["202507", "202508", "202509", "202511", "202512", "202601", "202602", "202603", "202604", "202605", "202606", "202607", "202608"]
    values = [100, 200, 201, 201, 201, 201, 201, 201, 201, 201, 201, 103, 208]
    payload = {"RESULTSET": [{"VALUES": {"SURVEY_DATES": dates, "VALUES": values}}]}
    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self): return json.dumps(payload).encode()
    env["urllib"] = types.SimpleNamespace(request=types.SimpleNamespace(Request=urllib.request.Request, urlopen=lambda *a, **k: Response()))
    result = env["boj_yoy"](ALIAS.partition(":")[2])
    assert result["value"] == 4.0 and result["prev"] == 3.0
    assert result["observation_date"] == "2026-08-01" and result["unit"] == "% YoY"
    # Without the year-earlier month, do not silently use the 12th prior row.
    del dates[1]; del values[1]
    assert env["boj_yoy"](ALIAS.partition(":")[2]) is None


def test_public_boundary_removes_cached_note_text_and_keeps_reference_ids():
    handler = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "lambda_handler")
    boundary = next(node for node in handler.body if isinstance(node, ast.For) and isinstance(node.target, ast.Name) and node.target.id == "public_row")
    rows = [{"symbol": "JPLG", "note_snippet": "private cached note", "note_ids": ["test-id"], "n_notes": 1}, {"symbol": "DXY"}]
    exec(compile(ast.Module(body=[boundary], type_ignores=[]), str(SOURCE), "exec"), {"out": {"symbols": rows}})
    assert all("note_snippet" not in row and row["note_text_private"] is True for row in rows)
    assert rows[0]["note_ids"] == ["test-id"] and rows[0]["n_notes"] == 1


def definition(sid="GDPC1", frequency="Q"):
    return {"id": sid, "frequency_short": frequency, "units": "Billions of Chained Dollars",
            "seasonal_adjustment": "Seasonally Adjusted Annual Rate", "title": "Real GDP"}


def test_quarterly_growth_uses_matching_quarter_not_twelfth_row():
    # Explicitly arrange 14 quarters, with different one-year and three-year levels.
    rows = [{"date": f"{year}-{month:02d}-01", "value": str(100 + year - 2023 + month)}
            for year in (2023, 2024, 2025, 2026) for month in (1, 4, 7, 10) if (year, month) <= (2026, 4)]
    result = calendar_yoy(rows, definition(), NOW)
    assert result["comparison_date"] == "2025-04-01"
    assert result["value"] == round((107 / 106 - 1) * 100, 6)
    assert result["calculation"]["annualized"] is False and result["frequency"] == "Q"


def test_month_gap_and_missing_latest_never_move_the_yoy_base():
    rows = [{"date": "2025-08-01", "value": "100"}, {"date": "2025-09-01", "value": "180"},
            {"date": "2026-07-01", "value": "104"}, {"date": "2026-08-01", "value": "105"}]
    result = calendar_yoy(rows, definition("CPIAUCSL", "M"), NOW)
    assert result["value"] == 5 and result["comparison_date"] == "2025-08-01" and result["prev"] is None
    for invalid in (rows[1:], rows + [{"date": "2026-09-01", "value": "."}],
                    rows + [{"date": "2026-08-02", "value": "110"}]):
        try: calendar_yoy(invalid, definition("CPIAUCSL", "M"), NOW)
        except ValueError: pass
        else: raise AssertionError("missing or conflicting calendar evidence accepted")


def proof():
    return {"contract": "source-evidence.v1", "captured": True, "sha256": "a" * 64, "key": "fixture"}


def yoy_row():
    row = calendar_yoy([{"date": "2025-08-01", "value": "100"}, {"date": "2026-08-01", "value": "105"}], definition("CPIAUCSL", "M"), NOW)
    row.update(evidence={"observations": proof(), "definition": proof()}, fetched_at=NOW.isoformat(), resolved_via="yoy:CPIAUCSL")
    return row


def test_curated_cache_cannot_use_world_bank_annual_or_old_unversioned_value():
    env = scope(); calls = []
    env["fred_yoy"] = lambda sid: calls.append(sid) or yoy_row()
    row = {"symbol": "USIRYY"}
    env["resolve_curated_yoy_row"](row, {"value": 2.95, "status": "LIVE", "source": "worldbank", "fetched_at": NOW.isoformat()}, NOW)
    assert row["value"] == 5 and calls == ["CPIAUCSL"]
    assert env["_family_try"]({"symbol": "USIRYY"}) is None
    cached = dict(row); calls.clear()
    env["resolve_curated_yoy_row"](row, cached, NOW)
    assert row["cached"] is True and not calls
    env["resolve_curated_yoy_row"](row, {"value": 2.95}, NOW, allow_fetch=False)
    assert row["value"] is None and row["quality"]["status"] == "unavailable"


def test_old_nominal_china_gdp_remains_stale_and_preserves_its_definition():
    result = calendar_yoy([{"date": "2022-07-01", "value": "100"}, {"date": "2023-07-01", "value": "106"}],
                          {**definition("CHNGDPNQDSMEI"), "title": "GDP Current Prices China", "units": "Yuan"}, NOW)
    result["evidence"] = {"observations": proof(), "definition": proof()}
    assert result["status"] == "STALE" and result["source_unit"] == "Yuan" and result["published_at"] is None
    assert not valid_yoy_row(result, "CNGDPYY", NOW)
    good = yoy_row()
    assert valid_yoy_row(good, "USIRYY", NOW)
    assert not valid_yoy_row(good, "USIRYY", NOW + timedelta(days=100))


class Banked:
    """The banks as yearly_rows reads them."""
    def __init__(self, **have): self.have = have
    def read(self, kind, name): return self.have.get(name)


def published(symbol, name, obs, cached=None, now=NOW):
    env, kept = scope(), []

    class Store:
        def get_object(self, Bucket, Key): raise AssertionError("no document is read here")
        def put_object(self, **kwargs): kept.append(kwargs["Key"])
    env.update(s3=Store(), _YEARLY={"banks": Banked(**{name: obs}), "done": set()}, _families=lambda: {})
    env["fred_yoy"] = lambda sid: (_ for _ in ()).throw(AssertionError("the stopped series was asked"))
    row = {"symbol": symbol}
    env["resolve_curated_yoy_row"](row, cached or {"value": -0.4, "status": "LIVE", "fetched_at": now.isoformat()}, now)
    return row, kept


CPI = "0703010601010030000.M"


def test_a_published_yearly_change_comes_with_its_own_month_and_its_readings():
    row, kept = published("JPIRYY", CPI, [["2026-06-01", 2.0], ["2026-07-01", 2.1]])
    assert row["value"] == 2.1 and row["prev"] == 2.0 and row["observation_date"] == "2026-07-01" and row["status"] == "LIVE" and row["unit"] == "% YoY"
    assert kept and valid_yoy_row(row, "JPIRYY", NOW) and not valid_yoy_row(row, "USIRYY", NOW)
    assert not valid_yoy_row(row, "JPIRYY", NOW + timedelta(days=100)), "an old month cannot stay current"
    for change in ({"value": None}, {"series_id": "JPNCPIALLMINMEI"}, {"unit": "Index"}, {"evidence": None}, {"comparison_date": "2025-06-01"}, {"frequency": "Q"}):
        assert not valid_yoy_row({**row, **change}, "JPIRYY", NOW), change
    again, _ = published("JPIRYY", CPI, None, cached=row)
    assert again["value"] == 2.1 and again["cached"], "a bank that does not answer today leaves the last good month"


def test_a_published_yearly_change_stays_blank_when_the_source_has_nothing_current():
    for obs in (None, [], [["2026-10-01", 2.1]], [["2021-06-01", -0.4]]):
        row, _ = published("JPIRYY", CPI, obs)
        assert row["value"] is None and row["status"] == "PENDING_RESOLUTION" and row["quality"]["status"] == "unavailable", obs


def test_china_growth_is_real_and_chile_is_worked_out_on_the_same_quarter():
    row, _ = published("CNGDPYY", "CHN", [["2026-01-01", 5.0], ["2026-04-01", 4.3]])
    assert row["value"] == 4.3 and row["frequency"] == "Q" and row["comparison_date"] == "2025-04-01" and valid_yoy_row(row, "CNGDPYY", NOW)
    chile = [["2025-01-01", 90.0], ["2025-04-01", 100.0], ["2025-07-01", 101.0], ["2025-10-01", 105.0], ["2026-01-01", 91.0], ["2026-04-01", 98.9]]
    row, _ = published("CLGDPYY", "CHL.B1GQ_Q_NSA_XDC.Q", chile)
    assert row["value"] == -1.1 and row["observation_date"] == "2026-04-01" and valid_yoy_row(row, "CLGDPYY", NOW)


def quarters(first, last, per_year):
    return [["%d-%02d-01" % (y, q * 3 + 1), round(100 * (1 + per_year / 100) ** (y - first + q / 4), 6)] for y in range(first, last + 1) for q in range(4)]


def test_other_countries_growth_must_equal_the_world_banks_year_and_never_a_level():
    today = date(2026, 12, 27)
    good = [o for o in quarters(2022, 2026, 3.0) if o[0] <= "2026-07-01"]
    read = lambda have: (lambda kind, name: have.get(name))
    bank = lambda value: (lambda fam, a2: (value, "2025"))
    hit = yearly_rows.pick("KRGDPYY", read({"KOR.B1GQ_Q_NSA_XDC.Q": good}), bank(3.0), today)
    assert hit["value"] == 3.0 and hit["day"] == "2026-07-01" and yearly_rows.row_of("KRGDPYY", hit)["unit"] == "% YoY"
    assert yearly_rows.pick("KRGDPYY", read({"KOR.B1GQ_Q_NSA_XDC.Q": good}), bank(6.0), today) is None, "another year than the World Bank's"
    jump = good[:-2] + [[d, v * 1.09] for d, v in good[-2:]]
    assert yearly_rows.pick("KRGDPYY", read({"KOR.B1GQ_Q_NSA_XDC.Q": jump}), bank(3.0), today) is None, "a new base year is not growth"
    assert yearly_rows.pick("KRGDPYY", read({"KOR.B1GQ_Q_NSA_XDC.Q": [o for o in good if o[0] < "2026-01-01"]}), bank(3.0), today) is None, "too old"
    apart = [[d, v * (1.03 if d == "2026-07-01" else 1)] for d, v in good]
    assert yearly_rows.pick("KRGDPYY", read({"KOR.B1GQ_Q_NSA_XDC.Q": good, "KOR.B1GQ_Q_SA_XDC.Q": apart}), bank(3.0), today) is None, "two official versions disagree"
    env = scope()
    env.update(_YEARLY={"banks": Banked(), "done": set()}, _families=lambda: {}, _family_try=lambda row: None)
    row = {"symbol": "KRGDPYY"}
    assert env["resolve_yearly_row"](row, {}, NOW, "NGDPRSAXDCKRQ") and row["value"] is None and row["status"] == "NO_FREE_SOURCE" and "KRGDPYY" in env["_YEARLY"]["done"]
    assert not env["resolve_yearly_row"]({"symbol": "KRIRYY"}, {}, NOW), "a row without a level series goes on to the other sources"
    kept = {"value": 3.4, "observation_date": "2026-04-01", "frequency": "Q", "resolved_via": "yearly:ns-imf-gdp:KOR", "status": "LIVE"}
    row = {"symbol": "KRGDPYY"}
    assert env["resolve_yearly_row"](row, kept, NOW, "NGDPRSAXDCKRQ") and row["value"] == 3.4 and row["cached"]
    row = {"symbol": "KRGDPYY"}
    assert env["resolve_yearly_row"](row, {**kept, "observation_date": "2025-07-01"}, NOW, "NGDPRSAXDCKRQ") and row["value"] is None
    # 3.38.0: MPRYY is manufacturing PRODUCTION: a producer price row kept from before is not carried on, and its plans read output
    assert all("PRMNTO01" in p[1] for p in yearly_rows.plans("JPMPRYY")) and yearly_rows.plans("CNMPRYY") == [] and yearly_rows.plans("USMPRYY") == []
    price_kept = {"value": 7.7, "observation_date": "2026-10-01", "frequency": "M", "resolved_via": "yearly:ns-japan:0703040400000030010.M", "status": "LIVE",
                  "definition": "Producer prices, change on a year earlier (Bank of Japan producer price index)"}
    assert not env["resolve_yearly_row"]({"symbol": "JPMPRYY"}, price_kept, NOW), "a producer price reading is not kept on a manufacturing production row"
    assert env["_price_reading"]({"source": "oecd:MEI PITGND01 (family)"}) and not env["_price_reading"]({"source": "oecd:JPNPRMNTO01GYSAM"})


def test_the_oecd_table_is_read_for_one_country_and_one_measure():
    head = "REF_AREA,TRANSACTION,TRANSFORMATION,ADJUSTMENT,TIME_PERIOD,OBS_VALUE\n"
    text = head + "CHN,B1GQ,GY,Y,2026-Q2,4.3\nCHN,B1GQ,GY,Y,2026-Q1,5.0\nCHN,B1GQ,G1,Y,2026-Q3,1.1\nJPN,B1GQ,GY,Y,2026-Q3,0.9\nCHN,B1GQ,GY,Y,2026-Q3,\n"
    assert yearly_read.g20_rows(text, "CHN") == [["2026-01-01", 5.0], ["2026-04-01", 4.3]]


def test_china_releases_are_read_in_their_own_sentence():
    page = ('<a href="./202612/t20261210_1.html">12.Industrial Producer Price Indexes in November 2026</a><a href="./202611/t20261109_2.html">Industrial Producer Price Indexes in October 2026</a>'
            '<a href="./202612/t20261217_3.html"><b>Total Retail Sales of Consumer Goods from January to November 2026</b></a><a href="https://elsewhere.example/x.html">2.Industrial Production Operation in November 2026</a>')
    assert yearly_web.release_link(page, "producer") == ("https://www.stats.gov.cn/english/PressRelease/202612/t20261210_1.html", "2026-11-01")
    assert yearly_web.release_link(page, "industry") is None, "only the office's own pages are opened"
    assert yearly_web.release_link(page, "retail")[1] == "2026-11-01"
    read = yearly_web.release_value
    up = "<p>In November 2026, China's producer price index for industrial products (PPI) increased by 5.3% year on year and decreased by 0.3% month on month. The purchasing price index increased by 8.4% year on year.</p>"
    assert read(up, "producer", "2026-11-01") == 5.3
    assert read(up.replace("increased by 5.3%", "decreased by 2.2%"), "producer", "2026-11-01") == -2.2
    assert read(up.replace("increased by 5.3% year on year and ", ""), "producer", "2026-11-01") is None, "the month's change is not the year's"
    work = "In November , the total value added of industrial enterprises above the designated size increased by 4.6% year on year in real terms. From January to November, the total value added of industrial enterprises above the designated size increased by 5.2% year on year."
    assert read(work, "industry", "2026-11-01") == 4.6
    shops = ("From January to November 2026, the total retail sales of consumer goods reached 46,056.0 billion yuan, up by 1.0% year on year. "
             "In November, the total retail sales of consumer goods reached 4,409.6 billion yuan, up by 0.5% year on year. Specifically, more was down by 9.9% year on year.")
    assert read(shops, "retail", "2026-11-01") == 0.5 and read(shops.replace("up by 0.5%", "down by 0.5%"), "retail", "2026-11-01") == -0.5
    assert read(shops, "retail", "2026-10-01") is None and read(work.replace("November", "February"), "industry", "2026-02-01") is None, "January and February come together"


def test_hong_kong_taiwan_eurostat_and_the_oecd_tables():
    def r(period, figure, freq="M", what="Year-on-year % change", sv="VAL_TX"): return {"freq": freq, "period": period, "sv": sv, "svDesc": what, "figure": figure}
    doc = {"dataSet": [r("202610", 65.6), r("202609", 64.9), r("202610", 700.1, what="HK$ million"), r("2025", 9.0, "Y"), r("202610", 1.0, sv="VAL_RX"), r("202608", "N.A.")]}
    assert yearly_web.hong_kong(doc, {"sv": "VAL_TX"}) == [["2026-09-01", 64.9], ["2026-10-01", 65.6]]
    assert yearly_web.hong_kong({"dataSet": [r("202609", 5.2, "Q")]}, {}) == [["2026-07-01", 5.2]], "a quarter is named by its last month"
    tw = {"data": {"structure": {"dimensions": {"series": [{"values": [{"id": "1"}, {"id": "3"}]}], "observation": [{"values": [{"id": "2026-Q%d" % q} for q in (1, 2, 3, 4)]}]}},
                   "dataSets": [{"series": {"0:0": {"observations": {"0": [99]}}, "1:0": {"observations": {"0": [15.44], "2": [14.39], "1": [0], "3": [0]}}}}]}}
    assert yearly_web.taiwan(tw, "3") == [["2026-01-01", 15.44], ["2026-04-01", 0.0], ["2026-07-01", 14.39]], "a quarter to come stands as 0 and is no reading"
    assert yearly_web.eurostat("geo,TIME_PERIOD,OBS_VALUE\nEL,2026-10,1.5\nEL,2026-09,1.0\nIT,2026-10,\n") == {"GR": [["2026-09-01", 1.0], ["2026-10-01", 1.5]]}
    assert yearly_web.oecd("REF_AREA,TIME_PERIOD,OBS_VALUE\nAUS,2026-Q3,0.81\n") == {"AUS": [["2026-07-01", 0.81]]}
    have, bad = yearly_web.read({"HK.exports", "ES.ip.BG"}, 2026, lambda url: json.dumps(doc) if "censtatd" in url else 1 / 0)
    assert list(have) == ["HK.exports"] and list(bad) == ["es.ip"], "one office that does not answer leaves the others"


def workbook(rows):
    """A small .xlsx as the offices write them: shared words, plain numbers, an empty cell."""
    import zipfile
    shared, body = [], ""
    for i, row in enumerate(rows, 1):
        cells = ""
        for col, x in row.items():
            if isinstance(x, str):
                shared.append(x)
                cells += '<c r="%s%d" s="1" t="s"><v>%d</v></c>' % (col, i, len(shared) - 1)
            else:
                cells += '<c r="%s%d"/>' % (col, i) if x is None else '<c r="%s%d"><v>%s</v></c>' % (col, i, x)
        body += '<row r="%d">%s</row>' % (i, cells) if cells else '<row r="%d"/>' % i
    raw = io.BytesIO()
    with zipfile.ZipFile(raw, "w") as z:
        z.writestr("xl/workbook.xml", '<workbook><sheets><sheet name="1.PPI" sheetId="1" r:id="rId7"/></sheets></workbook>')
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships><Relationship Id="rId7" Type="x" Target="worksheets/sheet1.xml"/></Relationships>')
        z.writestr("xl/sharedStrings.xml", "<sst>%s</sst>" % "".join("<si><r><t xml:space=\"preserve\">%s</t></r></si>" % x for x in shared))
        z.writestr("xl/worksheets/sheet1.xml", "<worksheet><sheetData>%s</sheetData></worksheet>" % body)
    return raw.getvalue()


def test_the_uk_canada_korea_and_india_producer_prices():
    assert yearly_web.ons({"months": [{"date": "2026 OCT", "value": "151.8"}, {"date": "2026 NOV", "value": "151.9"}]}) == [["2026-10-01", 151.8], ["2026-11-01", 151.9]]
    assert yearly_web.statcan([{"status": "SUCCESS", "object": {"vectorDataPoint": [{"refPer": "2026-11-01", "value": 146.2}, {"refPer": "2026-12-01", "value": None}]}}]) == [["2026-11-01", 146.2]]
    table = [{"A": "1. PPI"}, {}, {"A": "Weight", "D": "2026.10", "E": "2026.11p", "F": "Month-\r\non-month", "G": "Compared with previous year-end", "H": "Year-\r\non-year"}, {"A": None},
             {"A": "All Items", "C": 1000, "D": 129.76, "E": 129.27, "F": -0.4, "G": 6.2, "H": 6.6}, {"A": "Farm", "C": 30.9, "H": -0.7}]
    link = '<a class="x" href="/eng/bbs/E0000634/view.do?nttId=%d&amp;menuNo=400423"><b>%s</b></a>'
    home = link % (1, "Export/Import Price Indexes - November 2026") + link % (2, "Producer Price Index - November 2026(preliminary)")
    pages = {yearly_web.BOK: home, "https://www.bok.or.kr/eng/bbs/E0000634/view.do?nttId=2&menuNo=400423": '<a href="/fileSrc/eng/ab1/2/cd.xlsx ">Download</a>'}
    assert yearly_web.korea(pages.__getitem__, {"https://www.bok.or.kr/fileSrc/eng/ab1/2/cd.xlsx": workbook(table)}.__getitem__) == [["2026-11-01", 6.6]]
    assert yearly_web.korea(lambda u: link % (1, "Monetary Policy"), None) == [], "no release on the page leaves the row's last reading"
    table = yearly_web.sheets(workbook(table))["1.PPI"]
    head, total = next(r for r in table if "H" in r and "D" in r), next(r for r in table if r.get("C") == "1000")
    assert yearly_web.korea_table({"1": [head]}) == [] and yearly_web.korea_table({"1": [{**head, "H": "Since January"}, total]}) == [] and yearly_web.korea_table({"1": [head, total]})
    rows = [{"A": "Level", "C": "Commodity Name", "D": "Commodity Weight", "E": 45830, "F": 45983, "G": 46195, "H": 46348}, {"A": "All", "C": "ALL COMMODITIES", "D": 100, "E": 100.3, "F": 101.7, "G": 109.9, "H": 113.5}]
    got = yearly_web.india_table(yearly_web.sheets(workbook(rows)))
    assert [d for d, _ in got] == ["2025-06-01", "2025-11-01", "2026-06-01", "2026-11-01"]
    assert [round(v, 2) for _, v in yearly_rows.changes(got, "calc")] == [9.57, 11.6], "June's 9.57 is the number this row had"
    try:
        yearly_web.india_table({"1": [{"E": "45830"}, {"C": "FOOD", "E": "99"}]})
    except ValueError:
        pass
    else:
        raise AssertionError("another first line is not the total")
    hit = yearly_rows.pick("FRRSYY", lambda kind, name: [["2026-10-01", 1.2], ["2026-11-01", 0.83]] if kind == "direct" else None, lambda *a: None, date(2026, 12, 28))
    assert hit["value"] == 0.83 and "do not join" in yearly_rows.row_of("FRRSYY", hit)["resolution_note"]


def test_offices_fill_rows_and_the_last_reading_comes_from_the_row_itself():
    today = date(2026, 12, 28)
    hit = yearly_rows.pick("CNPPIYY", lambda kind, name: [["2026-11-01", 5.3]] if (kind, name) == ("web", "CN.producer") else None, lambda *a: None, today)
    row = yearly_rows.row_of("CNPPIYY", hit)
    assert row["value"] == 5.3 and row["prev"] is None and row["source"] == "office:CN.producer" and "Statistics of China" in row["definition"]
    old = {**row, "value": 4.9, "observation_date": "2026-10-01"}
    assert yearly_rows.next_after(old, row) and not yearly_rows.next_after({**old, "observation_date": "2026-09-01"}, row) and not yearly_rows.next_after({**old, "resolved_via": "te:api"}, row) and not yearly_rows.next_after({}, row)
    index = [["2025-11-01", 121.3], ["2026-10-01", 154.0], ["2026-11-01", 156.94]]
    assert yearly_rows.pick("TWIPYY", lambda kind, name: index, lambda *a: None, today)["value"] == 29.38
    names = list(yearly_rows.NATIONAL) + list(yearly_rows.OFFICE) + list(yearly_rows.WORKED) + [a + f for t in (yearly_rows.EUROSTAT, yearly_rows.EUROSTAT_ALL) for f, v in t.items() for a in v[2].split()]
    assert len(names) == len(set(names)) and all(len(yearly_rows.plans(s)) == 1 for s in names), "one source a row"
    row, kept = published("BRIPYY", "8888.11602.129314", [["2026-06-01", 1.7], ["2026-07-01", -1.0]])
    assert row["value"] == -1.0 and row["prev"] == 1.7 and kept and valid_yoy_row(row, "BRIPYY", NOW)


def test_a_series_fred_stopped_goes_on_at_its_publisher_only_while_current():
    from types import SimpleNamespace
    late, bank = {"STOPPED": {"whole": 1}, "GOING": {}}, {"obs": [["2026-07-01", 117.5], ["2026-08-01", 118.0]], "freq": "M", "source": "Statistics Bureau of Japan"}
    env = scope()
    env["direct_stand_in"] = SimpleNamespace(late=lambda: late, read=lambda sid: bank)
    rows = [{"symbol": s, "status": st, "value": v, "exact": {"value": "1"}} for s, st, v in (("STOPPED", "PENDING_RESOLUTION", None), ("GOING", "STALE", 5.0), ("STOPPED2", "LIVE", 7.0))]
    assert env["carry_on"](rows, NOW, lambda row: row["symbol"]) == 1
    assert rows[0]["value"] == 118.0 and rows[0]["status"] == "LIVE" and rows[0]["asof"] == "2026-08-01" and "exact" not in rows[0]
    assert rows[1]["value"] == 5.0 and rows[2]["value"] == 7.0
    assert env["carry_on"]([{"symbol": "STOPPED", "status": "STALE", "value": 1.0}], NOW + timedelta(days=200), lambda row: row["symbol"]) == 0


class ConditionalError(Exception):
    response = {"Error": {"Code": "PreconditionFailed"}}


class EvidenceS3:
    def __init__(self): self.objects = {}; self.last = None
    def put_object(self, **kwargs):
        self.last = kwargs
        assert kwargs["IfNoneMatch"] == "*"
        if kwargs["Key"] in self.objects: raise ConditionalError()
        self.objects[kwargs["Key"]] = kwargs
    def get_object(self, **kwargs):
        item = self.objects[kwargs["Key"]]
        return {"Body": io.BytesIO(item["Body"]), "Metadata": item["Metadata"]}


def test_evidence_archive_is_conditional_replayable_and_credential_free():
    s3 = EvidenceS3(); raw = b'{"value":105}'
    url = "https://user:private@api.stlouisfed.org/fred/series?series_id=CPIAUCSL&api_key=secret&token=other#private"
    first = capture(s3, "test", "fred", url, raw, NOW)
    second = capture(s3, "test", "fred", url, raw, NOW + timedelta(days=1))
    assert first == second and len(first["sha256"]) == 64 and read_verified(s3, "test", first) == raw
    assert all(secret not in json.dumps(s3.last["Metadata"]) for secret in ("secret", "private", "other", "user:"))
    s3.objects[first["key"]]["Body"] = gzip.compress(b'{"value":106}')
    try: read_verified(s3, "test", first)
    except ValueError: pass
    else: raise AssertionError("tampered evidence accepted")


def test_evidence_archive_failure_cannot_return_a_success_receipt():
    class Denied:
        def put_object(self, **kwargs): raise PermissionError("fixture")
    try: capture(Denied(), "test", "fred", "https://fred.stlouisfed.org/series/CPIAUCSL", b"x", NOW)
    except PermissionError: pass
    else: raise AssertionError("failed archive marked captured")


def test_fred_fetch_archives_exact_bodies_and_validates_definition_identity():
    env = scope(); s3 = EvidenceS3()
    payloads = {"observations": {"observations": [{"date": "2025-08-01", "value": "100"}, {"date": "2026-08-01", "value": "105"}]},
                "definition": {"seriess": [definition("CPIAUCSL", "M")]}}
    def open_source(request, timeout):
        return io.BytesIO(json.dumps(payloads["observations" if "/observations?" in request.full_url else "definition"]).encode())
    env.update(_FRED_CALLS={"n": 0}, FRED_KEY="private-fixture", S3_BUCKET="test", s3=s3, capture=capture,
               time=types.SimpleNamespace(sleep=lambda *a: None),
               urllib=types.SimpleNamespace(request=types.SimpleNamespace(Request=urllib.request.Request, urlopen=open_source)))
    row = env["fred_yoy"]("CPIAUCSL")
    assert row["value"] == 5 and len(row["evidence"]) == 2
    assert json.loads(read_verified(s3, "test", row["evidence"]["observations"])) == payloads["observations"]
    payloads["definition"]["seriess"][0]["id"] = "WRONG"
    assert env["fred_yoy"]("CPIAUCSL") is None


def test_consumer_checks_reject_malformed_proof_and_value_drift():
    row = yoy_row()
    for key, bad in (("quality", []), ("evidence", []), ("evidence", {"observations": [], "definition": {}}),
                     ("v", 999), ("value", True), ("value", float("nan")), ("calculation", {})):
        assert not valid_yoy_row({**row, key: bad}, "USIRYY", NOW), key


def test_a_country_bond_yield_and_the_gap_between_two_come_from_the_banks():
    files = {yield_rows.LIB: {"series": [{"id": "TW02Y", "obs": [["2026-10-19", 1.622], ["2026-12-24", 1.45], ["2026-12-25", 1.46]]}, {"id": "TWBUND", "obs": []}]},
             yield_rows.PAR: {"rows": {"2026-12-23": {"2Y": 4.8}, "2026-12-24": {"2Y": 4.85}}},
             yield_rows.OFF % "ph-2y-tv": {"observations": [{"date": "2026-12-25", "value": 7.385}]}, yield_rows.OFF % "jp-2y-mof": {"observations": [{"date": "2026-12-25", "value": 1.7}]}, yield_rows.OFF % "vn-3m-tv": {"observations": [{"date": "2026-11-01", "value": 3.0}]}}

    class Store:
        def get_object(self, Bucket, Key):
            return {"Body": io.BytesIO(gzip.compress(json.dumps(files[Key]).encode()))}
    y, day = yield_rows.Yields(Store(), "b"), date(2026, 12, 28)
    a = y.pick("TW02Y", ["TVC"], day)
    assert (a["value"], a["prev"], a["asof"], a["unit"], a["status"]) == (1.46, 1.45, "2026-12-25", "%", "LIVE") and "Taiwan" in a["source"]
    b = y.pick("TW02Y-TVC:US02Y", ["TVC"], day)
    assert b["value"] == -3.4 and b["asof"] == "2026-12-24" and b["prev"] is None and b["unit"] == "percentage points"      # the same day on both sides
    assert y.pick("TW02Y", ["1-TVC"], day)["value"] == 1.46 and y.pick("TW02Y", ["1-TVC", "TVC"], day)["value"] == 1.46        # the plain name is the yield, never 1 minus it
    assert y.pick("TW02Y-TVC:US02Y", ["1-TVC"], day) is None
    assert y.pick("JP02Y", ["TVC"], day)["value"] == 1.7 and "Finance" in y.pick("JP02Y", ["TVC"], day)["source"]
    assert y.pick("PH02Y", ["TVC"], day)["value"] == 7.385
    assert y.pick("VN03MY", ["TVC"], day) is None and y.pick("PE02Y", ["TVC"], day) is None                                     # too old, or no bank
    assert yield_rows.legs("TW02Y", ["NYSE"]) is None and yield_rows.legs("TW02Y-FRED:DGS2", ["TVC"]) is None and yield_rows.legs("AAPL", ["TVC"]) is None


if __name__ == "__main__":
    tests = [fn for name, fn in sorted(globals().items()) if name.startswith("test_") and callable(fn)]
    for test in tests: test()
    print(f"TradingView macro contracts passed: {len(tests)}")
    import subprocess
    subprocess.run([sys.executable, str(Path(__file__).with_name('test_fred_levels.py'))], check=True)
    subprocess.run([sys.executable, str(Path(__file__).with_name('test_prices.py'))], check=True)
