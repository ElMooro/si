"""A fund the flow source left out has no reading, and no sector is named when none was read."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("optflow", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def test_no_flow_is_no_reading():
    L.fetch_all = lambda *a, **k: {}
    L.issuer_flows = lambda now=None: {}
    r = L.get_fund_flows()
    assert r["n_with_flow"] == 0 and all(e["flow_5d"] is None and e["flow_direction"] == "NO_DATA" for e in r["etf_flows"])
    assert r["sector_rotation"]["top_inflow"] is None and r["risk_appetite"]["regime"] == "NO_DATA" and r["market_flow"]["net_5d"] is None


def test_known_flows_still_rank():
    L.issuer_flows = lambda now=None: {}
    rows = lambda x: {"results": [{"fund_flow": x, "effective_date": "2026-12-22", "nav": 10, "shares_outstanding": 5}] * 5}
    L.fetch_all = lambda *a, **k: {"flow_XLF": rows(1e8), "flow_XLK": rows(-1e8)}
    r = L.get_fund_flows()
    assert (r["sector_rotation"]["top_inflow"], r["sector_rotation"]["top_outflow"]) == ("XLF", "XLK") and r["etf_flows"][-1]["flow_5d"] is None


READ = L.issuer_flows


def test_the_systems_own_fund_flows_stand_in():
    import io, json
    from datetime import datetime
    win = lambda v, end="2026-12-22", st="complete_descriptive_estimate": {"status": st, "value_decimal": v, "end_date": end}
    doc = {"by_etf": {"XLF": {"flow_windows": {"1d": win("394960280.0"), "5d": win("-122442319.85"), "20d": win(None, st="incomplete")}, "identity": {"nav_decimal": "55.123"}, "shares_outstanding": 907645427.0},
                      "XLV": {"flow_windows": {"1d": win("1"), "5d": win("686375984.6"), "20d": win("2")}},
                      "OLD": {"flow_windows": {"5d": win("5", end="2026-10-01")}}, "PART": {"flow_windows": {"5d": win("5", st="incomplete")}}}}
    sys.modules["boto3"].client = lambda *a, **k: types.SimpleNamespace(get_object=lambda **k: {"Body": io.BytesIO(json.dumps(doc).encode())})
    own = READ(datetime(2026, 12, 23))
    assert set(own) == {"XLF", "XLV"} and own["XLF"]["flow_5d"] == -122442320 and own["XLF"]["flow_direction"] == "OUTFLOW" and own["XLF"]["flow_20d"] is None and own["XLF"]["nav"] == 55.12
    L.fetch_all = lambda *a, **k: {}
    L.issuer_flows = lambda now=None: own
    r = L.get_fund_flows()
    assert r["n_with_flow"] == 2 and (r["sector_rotation"]["top_inflow"], r["sector_rotation"]["top_outflow"]) == ("XLV", "XLF")
    spy = next(e for e in r["etf_flows"] if e["ticker"] == "SPY")
    assert spy["flow_5d"] is None and spy["flow_direction"] == "NO_DATA"
    def boom(*a, **k): raise OSError
    sys.modules["boto3"].client = boom
    assert READ() == {}


def test_a_ticker_without_contracts_has_no_sentiment():
    L.fetch_all = lambda *a, **k: {}
    L.safe_fetch = lambda *a, **k: {}
    rows = L.get_options_data()["options_flow"]
    assert rows and all(x["sentiment"] == "NO_DATA" and x["pc_ratio"] is None and x["contracts_analyzed"] == 0 for x in rows)
