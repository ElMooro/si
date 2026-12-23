"""The reason written on an earnings buy uses the feed's real fields; no network, no AWS."""
import ast
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "source/lambda_function.py"
ENV = {}
exec(compile(ast.Module([n for n in ast.parse(SRC.read_text()).body if isinstance(n, ast.FunctionDef) and n.name == "pead_rationale"], []), "x", "exec"), ENV)
why = ENV["pead_rationale"]


def test_real_fields_and_no_made_up_zero():
    assert why({"eps_actual": 3.29, "eps_prior_quarter": 2.75, "returns": {"1d": 7.87}}) == "PEAD: EPS +19.6% on the quarter before (no estimate to beat), 1d +7.9%"
    assert why({"eps_surprise_pct": 4.2, "return_1d_pct": 1}) == "PEAD: beat +4.2%, 1d +1.0%"
    assert why({"eps_actual": 0.4, "eps_prior_quarter": -0.1, "returns": {}}) == "PEAD: EPS 0.40 (no estimate to beat)"
    assert "+0.0%" not in why({})
