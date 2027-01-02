"""The base rate uses only days on which the insider feed was about as wide as today's. No network, no AWS."""
import importlib.util
import json
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / "source/lambda_function.py"


def run(old_days, same_days):
    fake = types.ModuleType("boto3")
    fake.client = lambda *a, **k: None
    spec = importlib.util.spec_from_file_location("iic", SRC)
    m = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"boto3": fake}):
        spec.loader.exec_module(m)
    names = ["B%02d" % i for i in range(40)]
    day = lambda n: (datetime.now(timezone.utc) - timedelta(days=n)).strftime("%Y-%m-%d")  # noqa: E731
    obs = {"Banks": {**{day(60 + i): 5 + i % 2 for i in range(old_days)}, **{day(1 + i): 39 + i % 4 for i in range(same_days)}}}
    docs = {"data/universe.json": {"stocks": [{"symbol": n, "industry": "Banks", "sector": "F", "market_cap": 1} for n in names * 2]},
            "data/insider-clusters.json": {"all_ticker_buys": [{"ticker": n, "total_value": 10, "has_ceo": True} for n in names]},
            m.HIST_KEY: {"obs": obs}}
    out = {}
    m._load = lambda k: json.loads(json.dumps(docs.get(k)))
    m.S3 = types.SimpleNamespace(put_object=lambda **k: out.update({k["Key"]: json.loads(k["Body"])}))
    m.lambda_handler({}, None)
    return out[m.OUT_KEY], out[m.HIST_KEY]


def test_a_wider_feed_is_no_signal():
    doc, hist = run(100, 0)
    row = doc["industries"][0]
    assert row["z_vs_own_history"] is None and row["tier"] == "PEER_CLUSTER_EXEC" and row["awaiting_base_rate"] is True
    assert len(hist["obs"]["Banks"]) == 101                         # nothing is dropped from the record


def test_same_width_days_are_the_base():
    row = run(100, 20)[0]["industries"][0]
    assert row["hist_n"] == 21 and abs(row["z_vs_own_history"]) < 1 and row["tier"] == "PEER_CLUSTER_EXEC"
