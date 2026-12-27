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
from evidence_store import capture, read_verified
FUNCTIONS = {"boj_yoy", "resolve_jplg_row", "_family_try", "resolve_curated_yoy_row", "resolve_published_yoy_row", "resolve_yearly_row", "yearly_hit", "carry_on", "fred_yoy"}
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


def test_the_oecd_table_is_read_for_one_country_and_one_measure():
    head = "REF_AREA,TRANSACTION,TRANSFORMATION,ADJUSTMENT,TIME_PERIOD,OBS_VALUE\n"
    text = head + "CHN,B1GQ,GY,Y,2026-Q2,4.3\nCHN,B1GQ,GY,Y,2026-Q1,5.0\nCHN,B1GQ,G1,Y,2026-Q3,1.1\nJPN,B1GQ,GY,Y,2026-Q3,0.9\nCHN,B1GQ,GY,Y,2026-Q3,\n"
    assert yearly_read.g20_rows(text, "CHN") == [["2026-01-01", 5.0], ["2026-04-01", 4.3]]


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


if __name__ == "__main__":
    tests = [fn for name, fn in sorted(globals().items()) if name.startswith("test_") and callable(fn)]
    for test in tests: test()
    print(f"TradingView macro contracts passed: {len(tests)}")
    import subprocess
    subprocess.run([sys.executable, str(Path(__file__).with_name('test_fred_levels.py'))], check=True)
    subprocess.run([sys.executable, str(Path(__file__).with_name('test_prices.py'))], check=True)
