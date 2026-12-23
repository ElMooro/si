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
    r = L.get_fund_flows()
    assert r["n_with_flow"] == 0 and all(e["flow_5d"] is None and e["flow_direction"] == "NO_DATA" for e in r["etf_flows"])
    assert r["sector_rotation"]["top_inflow"] is None and r["risk_appetite"]["regime"] == "NO_DATA" and r["market_flow"]["net_5d"] is None


def test_known_flows_still_rank():
    rows = lambda x: {"results": [{"fund_flow": x, "effective_date": "2026-12-22", "nav": 10, "shares_outstanding": 5}] * 5}
    L.fetch_all = lambda *a, **k: {"flow_XLF": rows(1e8), "flow_XLK": rows(-1e8)}
    r = L.get_fund_flows()
    assert (r["sector_rotation"]["top_inflow"], r["sector_rotation"]["top_outflow"]) == ("XLF", "XLK") and r["etf_flows"][-1]["flow_5d"] is None
