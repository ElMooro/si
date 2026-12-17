"""Pure tests for macro-surprise 1.1.0: stale gate + OECD leading indicator."""
import os, sys, types
from datetime import date
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "x")
import lambda_function as L  # noqa: E402

def test_stale_gate():
    t = date(2026, 12, 17)
    assert L.is_stale("2020-02-01", "PAYEMS", t)
    assert not L.is_stale("2026-10-01", "PAYEMS", t)
    assert L.is_stale("2026-10-01", "ICSA", t)
    assert not L.is_stale("2026-07-01", "GDPC1", t)
    assert L.is_stale("bad", "X", t)

def test_oecd_obs():
    doc = {"by_country": {"USA": {"history_24m": [{"p": "2026-02", "v": 100.2}, {"p": "2026-01", "v": 100.1}, {"p": "2026-03", "v": None}]}}}
    o = L.oecd_cli_obs(doc)
    assert [x["date"] for x in o] == ["2026-01-01", "2026-02-01"]
    assert L.oecd_cli_obs(None) == []

def test_no_usslind():
    assert "USSLIND" not in L.INDICATORS
    assert L.INDICATORS["OECD_CLI_US"]["source"] == "oecd-cli"

if __name__ == "__main__":
    n = 0
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f(); n += 1
    print(f"{n} pass")
