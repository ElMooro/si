"""Consumer tests: unitless fallbacks cannot recreate a rejected curated metric."""
import ast
import io
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "shared"))
from indicator_age import EURO, aged, as_day, policy_rate
from macro_observations import CURATED_YOY, YOY_CONTRACT, calendar_yoy, finite, valid_yoy_row
SOURCE = Path(__file__).resolve().parents[1] / "source/lambda_function.py"
NOW = datetime(2026, 9, 18, tzinfo=timezone.utc)


class Clock:
    @staticmethod
    def now(tz): return NOW


def run(vault, extra=None):
    feeds = {"data/tradingview.json": vault, "data/families.json": {"families": {"IRYY": {"US": [2.95, "2024-01-01"]}}},
             "data/te-feed.json": {"prices": {"USIRYY": {"value": 88}, "CNGDPYY": {"value": 21.05}, "OTHER": {"value": 10}}},
             "data/symbol-feed.json": {"prices": {"USIRYY": {"value": 99}}}}
    feeds.update(extra or {})
    output = []
    class S3:
        def put_object(self, **kw): output.append(json.loads(kw["Body"]))
    tree = ast.parse(SOURCE.read_text(encoding="utf8"))
    env = dict(json=json, time=time, datetime=Clock, timezone=timezone, CURATED_YOY=CURATED_YOY,
               YOY_CONTRACT=YOY_CONTRACT, finite=finite, valid_yoy_row=valid_yoy_row,
               BUCKET="fixture", EURO=EURO, aged=aged, policy_rate=policy_rate, MARKER="fixture", S3=S3())
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef)], type_ignores=[]), str(SOURCE), "exec"), env)
    env["load"] = lambda key: feeds.get(key, {})
    env["lambda_handler"]({}, None)
    return output[0]


def test_legacy_percentage_cannot_escape_through_any_fallback():
    result = run({"symbols": [{"symbol": "USIRYY", "status": "LIVE", "value": 2.95}]})
    assert "USIRYY" not in result["indicators"] and "CNGDPYY" not in result["indicators"]
    assert result["gaps"]["USIRYY"]["last_observed_value"] == 2.95
    assert result["indicators"]["OTHER"]["v"] == 10


def test_full_definition_and_evidence_survive_bus_transport():
    row = calendar_yoy([{"date": "2025-08-01", "value": "100"}, {"date": "2026-08-01", "value": "105"}],
                      {"id": "CPIAUCSL", "frequency_short": "M", "units": "Index", "seasonal_adjustment": "SA"}, NOW)
    proof = {"contract": "source-evidence.v1", "captured": True, "sha256": "a" * 64, "key": "fixture"}
    row.update(symbol="USIRYY", source="fred_yoy:CPIAUCSL", evidence={"observations": proof, "definition": proof})
    result = run({"symbols": [row], "generated_at": NOW.isoformat()})
    actual = result["indicators"]["USIRYY"]
    assert actual["v"] == 5 and actual["evidence"] == row["evidence"] and actual["source_unit"] == "Index"
    assert actual["comparison_date"] == "2025-08-01" and valid_yoy_row(actual, "USIRYY", NOW)
    assert result["source_generated_at"] == NOW.isoformat()


def test_old_readings_leave_the_bus_with_their_date():
    r = run({"symbols": [{"symbol": "TRIPYY", "status": "LIVE", "value": -0.39, "asof": "oecd:2023-11", "source": "oecd:MEI (family)"},
                         {"symbol": "USGDG", "status": "LIVE", "value": 117.6, "asof": "wb:2025", "source": "wb:x (family)"}]},
            {"data/fleet-inventory.json": {"prices": {"UNRATE": {"value": 5.9, "asof": "2021-06-01", "src": "data/archive"},
                                                      "MMM": {"value": 100, "src": "data/stock-xray.json"}}},
             "data/symbol-feed.json": {"prices": {"SPX": {"value": 1, "asof": "2026-07-31"}, "VIX3M": {"value": 20, "asof": "2026-09-17"}}},
             "data/fred-cache.json": {"UNRATE": [{"date": "2026-08-01", "value": 4.1}, {"date": "2026-07-01", "value": 4.1}]}})
    b = r["indicators"]
    assert b["UNRATE"] == {"v": 4.1, "asof": "2026-08-01", "src": "fred:UNRATE"}
    assert "TRIPYY" not in b and "MMM" not in b and "SPX" not in b
    assert "USGDG" in b and "VIX3M" in b and r["aged_out"]["n"] == 3


def test_policy_rates_come_from_the_bis():
    fam = {"JP": [1.25, "bis:2026-09-15"], "GB": [4.0, "bis:2026-09-14"], "DE": [3.0, "bis:1998-12-31"],
           "XM": [2.5, "bis:2026-09-15"], "AR": [29.0, "bis:2025-07-10"]}
    r = run({"symbols": [{"symbol": "GBINTR", "status": "LIVE", "value": 5.2, "asof": "2026-08-01", "source": "fred:IRLTLT01GBM156N"},
                         {"symbol": "DEINTR", "status": "LIVE", "value": 3.3, "asof": "2026-08-01", "source": "fred:IRLTLT01DEM156N"},
                         {"symbol": "USINTR", "status": "LIVE", "value": 4.14, "asof": "2026-09-17", "source": "fred:DFF"},
                         {"symbol": "ARINTR", "status": "LIVE", "value": 29, "asof": "bis:2025-07-10", "source": "bis:CBPOL (family)"}]},
            {"data/te-feed.json": {"prices": {"JPINTR": {"value": 1.0, "asof": "2026-07-31"}}}, "data/families.json": {"families": {"INTR": fam}}})
    b = r["indicators"]
    assert (b["GBINTR"]["v"], b["DEINTR"]["v"], b["JPINTR"]["v"], b["USINTR"]["v"]) == (4.0, 2.5, 1.25, 4.14)
    assert "ARINTR" not in b and "bis" in b["JPINTR"]["src"]


def test_dates_in_every_spelling():
    got = [str(as_day(x)) for x in ("2026-07-31", "bis:2026-12-15", "oecd:2023-11", "imf:2026-M08", "05/08/2026", "wb:2025", "2026-Q2", "2026-07-01 YoY", "norges-bank")]
    assert got == ["2026-07-31", "2026-12-15", "2023-11-28", "2026-08-28", "2026-08-05", "2025-12-31", "2026-06-28", "2026-07-01", "None"]


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for test in tests: test()
    print("Indicator bus tests passed:", len(tests))
