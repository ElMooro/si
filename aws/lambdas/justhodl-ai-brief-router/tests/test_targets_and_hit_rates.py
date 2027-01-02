"""Targets index and opportunity ranking, on the real functions with an in-memory store; no network, no AWS."""
import ast
import time
import traceback
import types
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

SOURCE = Path(__file__).resolve().parent.parent / "source/lambda_function.py"
NOW = datetime.now(timezone.utc)
DAY = lambda n: (NOW - timedelta(days=n)).strftime("%Y-%m-%d")


def functions(store):
    tree = ast.parse(SOURCE.read_text())
    ranker = [n.name for n in tree.body if isinstance(n, ast.FunctionDef) and "opportunity-rankings.json" in ast.unparse(n)]
    want = {"_sniffer_last_seen", "_update_targets_index", *ranker}
    env = {"datetime": datetime, "timedelta": timedelta, "timezone": timezone, "time": time, "traceback": traceback,
           "s3io": types.SimpleNamespace(get_json=lambda k, default=None: deepcopy(store.get(k, default)),
                                         put_json=lambda k, d, **kw: store.__setitem__(k, deepcopy(d)))}
    exec(compile(ast.Module([n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in want], []), str(SOURCE), "exec"), env)
    return env, ranker[0]


def history(days_ago, name="BTC"):
    ts = DAY(days_ago) + "T13:00:00+00:00"
    return {"generated_at": ts, "snapshots": [{"ts": ts}], "stats_7d": {"most_targeted_assets": [{"asset": name, "n_times": 2}],
                                                                       "most_targeted_instruments": [{"instrument": "TLT", "n_times": 3}]}}


KEY = "data/_alerts/targets-index.json"


def test_a_stopped_source_gives_no_new_sightings_and_its_targets_drop_off():
    store = {KEY: {"equity_targets": [{"asset": "BTC", "n_digest_appearances": 745, "first_seen": "2026-08-05", "last_seen": DAY(0)}],
                   "macro_targets": [{"instrument": "TLT", "n_digest_appearances": 1145, "last_seen": DAY(0)}]}}
    env, _ = functions(store)
    out = env["_update_targets_index"](history(139), history(139), "open", DAY(0))
    assert out["equity_targets"] == [] and out["macro_targets"] == []
    assert out["sources"]["equity"] == {"last_snapshot": DAY(139), "is_fresh": False}


def test_a_slot_counts_once_and_old_slots_leave_the_window():
    old = {"asset": "BTC", "n_digest_appearances": 745, "slots": [DAY(45) + "|open", DAY(2) + "|open", DAY(2) + "|close"], "last_seen": DAY(2)}
    store = {KEY: {"equity_targets": [old], "macro_targets": []}}
    env, _ = functions(store)
    for _i in range(5):
        out = env["_update_targets_index"](history(0), history(0), "open", DAY(0))
    e = out["equity_targets"][0]
    assert e["n_digest_appearances"] == 3 and e["sessions"] == {"open": 2, "close": 1} and e["is_recent"] and e["last_seen"] == DAY(0)
    assert out["macro_targets"][0]["n_digest_appearances"] == 1


def test_a_claimed_confidence_is_never_published_as_a_hit_rate():
    store = {"data/_skill/frontrun-skill-index.json": {"by_engine": {
        "sustained_target_equity": {"n_scored": 4, "n_correct": 0, "hit_rate": 0.0, "avg_claimed_confidence": 0.95},
        "equity_frontrun_sniffer": {"n_scored": 21, "hit_rate": 0.24, "avg_claimed_confidence": 0.44}}}}
    env, ranker = functions(store)
    fn = env[ranker]; n = fn.__code__.co_argcount
    fn(*[{} if v == "cfg" else "x" for v in fn.__code__.co_varnames[:n]])
    d = store["data/_skill/opportunity-rankings.json"]
    assert d["engine_hit_rates"] == {"equity_frontrun_sniffer": 0.24, "sustained_target_equity": None}
    assert d["too_few_graded_calls"]["sustained_target_equity"] == {"n_scored": 4, "n_correct": 0, "avg_claimed_confidence": 0.95}
