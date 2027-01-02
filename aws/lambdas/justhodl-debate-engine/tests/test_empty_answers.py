"""An empty answer is not a vote to hold."""
import ast
import json
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
KEEP = {"parse_persona_json", "run_persona", "synthesize"}
ns = {"json": json, "MAX_TOKENS_PER_PERSONA": 1}
exec(compile(ast.Module([n for n in ast.parse(SRC).body if getattr(n, "name", "") in KEEP or
     (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") in ("VOTES", "MIN_VOTES"))], []), "de", "exec"), ns)


def ask(text):
    ns["call_claude"] = lambda *a, **k: (text, None)
    return ns["run_persona"]("VALUE", {"icon": "", "system_prompt": ""}, {"symbol": "PLTR"})


def test_empty_answers_give_no_reading():
    empty = ask("")
    assert empty["verdict"] == "NO_READING" == ask("{}")["verdict"] == ask("not json")["verdict"] and ask('{"verdict":"HOLD"}')["verdict"] == "HOLD"
    s = ns["synthesize"]("PLTR", {}, [empty] * 5)
    assert s["consensus_verdict"] == "NO_READING" and s["consensus_direction"] is None
    assert s["verdict_counts"] == {"BUY": 0, "HOLD": 0, "SELL": 0, "ERROR": 0, "NO_READING": 5} and s["dissenters"] == []


def test_real_votes_still_count():
    s = ns["synthesize"]("MU", {}, [{"verdict": "BUY"}] * 3 + [{"verdict": "SELL", "name": "SHORT"}, {"verdict": "NO_READING"}])
    assert s["consensus_verdict"] == "BUY" and len(s["dissenters"]) == 1
    assert ns["synthesize"]("MU", {}, [{"verdict": "HOLD"}] * 5)["consensus_verdict"] == "HOLD"
