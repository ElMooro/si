"""With the options feed off there is no put/call and no gamma reading: zeros used to read as "complacency" and "dealers short gamma"."""
import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "aws/lambdas/justhodl-options-flow/source/lambda_function.py"


def tail(name, start):
    """The last statements of one function, from the first that names `start`, run as written."""
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    i = next(k for k, n in enumerate(fn.body) if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == start)
    mod = ast.Module(body=[ast.FunctionDef(name="f", args=ast.arguments(posonlyargs=[], args=[ast.arg(arg="v")], kwonlyargs=[], kw_defaults=[], defaults=[]),
                                          body=ast.parse("globals().update(v)").body + fn.body[i:], decorator_list=[], type_params=[])], type_ignores=[])
    ns = {}
    exec(compile(ast.fix_missing_locations(mod), str(SRC), "exec"), ns)
    return ns["f"]


def owner(word):
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    return next(n.name for n in tree.body if isinstance(n, ast.FunctionDef) and any(isinstance(x, ast.Constant) and x.value == word for x in ast.walk(n)) and n.name != "generate_signals")


def test_no_contracts_is_no_put_call_reading():
    f = tail(owner("ELEVATED_HEDGING"), "tpc")
    none = f(dict(total_cv=0, total_pv=0, total_cp=0, total_pp=0, flows=[]))
    assert none["pc_signal"] == "NO_DATA" and none["total_put_call_ratio"] is None and none["net_premium"] is None
    some = f(dict(total_cv=100, total_pv=50, total_cp=9, total_pp=4, flows=[]))
    assert some["pc_signal"] == "COMPLACENCY" and some["total_put_call_ratio"] == 0.5
    assert f(dict(total_cv=0, total_pv=0, total_cp=0, total_pp=0, flows=[]))["pc_description"].startswith("No option contracts")


def test_no_contracts_is_no_gamma_warning():
    f = tail(owner("POSITIVE_GAMMA"), "sorted_s")
    none = f(dict(strike_gamma={}, net=0, tcg=0, tpg=0, spy_price=700.0))
    assert none["regime"] == "NO_DATA" and none["total_gex"] is None and none["spy_price"] == 700.0
    assert f(dict(strike_gamma={700: -5.0}, net=-5, tcg=0, tpg=-5, spy_price=700.0))["regime"] == "NEGATIVE_GAMMA"


def test_a_marker_is_never_the_last_reading():
    from datetime import datetime, timezone
    src = (SRC.parents[2] / "justhodl-options-gamma/source/lambda_function.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    ns = {"datetime": datetime}
    exec(compile(ast.Module(body=[n for n in tree.body if getattr(n, "name", "") in ("last_reading", "empty_chain") or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "MARKERS")],
                            type_ignores=[]), "gamma", "exec"), ns)
    now = datetime(2026, 12, 22, 21, 0, tzinfo=timezone.utc)
    real = {"generated_at": "2026-12-21T20:50:00+00:00", "total_gex": 1.2e9, "regime": "long_gamma"}
    assert ns["last_reading"](real) == ("2026-12-21T20:50:00+00:00", 1.2e9, "long_gamma")
    carried = {"generated_at": "2026-12-22T01:00:00+00:00", "regime": "market_closed", "last_valid_at": real["generated_at"], "last_valid_total_gex": 1.2e9, "last_valid_regime": "long_gamma"}
    assert ns["last_reading"](carried)[0] == real["generated_at"] and ns["empty_chain"](carried, now)[0] == "market_closed"
    marker = {"generated_at": "2026-12-21T21:50:29+00:00", "regime": "market_closed", "last_valid_at": "2026-12-21T21:45:29+00:00", "last_valid_total_gex": None, "last_valid_regime": "market_closed"}
    assert ns["last_reading"](marker) == (None, None, None)
    state, words = ns["empty_chain"](marker, now)
    assert state == "no_options_feed" and "feed is off" in words
