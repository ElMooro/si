"""The signs read fields that exist, and a scenario with no sign met does not lead."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("scen", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)
STATE = {"credit_stress": {"current_bps": {"BAMLH0A0HYM2": 340.0, "BAMLH0A3HYC": 1342.0}}, "report": {"research_brief": {"scores": {"vix": 17.35}}},
         "regime_composite": {"composite_score": 58.3}, "correlation_breaks": {"n_pairs_above_3sigma": 4},
         "dollar_desk": L.dollar_index({"currencies": [{"ccy": "EUR"}, {"ccy": "USD", "pair": "DXY", "quote": 111.0}]})}


def by_key(state): return {s["key"]: L.compute_scenario_probability(s, state) for s in L.SCENARIOS}


def test_signs_are_measured():
    r = by_key(STATE)
    assert (r["GOLDILOCKS"]["n_probes_matched"], r["GOLDILOCKS"]["n_probes_measured"]) == (3, 3) and r["GOLDILOCKS"]["probability_pct"] == 60.0
    assert r["CHINA_SLOWDOWN"]["n_probes_matched"] == 3 and r["CREDIT_EVENT"]["probability_pct"] == 20.0


def test_empty_input_is_unmeasured():
    r = by_key({})
    assert all(x["n_probes_measured"] == 0 and x["measured_weight_pct"] == 0 and x["probability"] == 0 for x in r.values())
