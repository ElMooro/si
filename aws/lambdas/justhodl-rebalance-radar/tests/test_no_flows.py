"""No readable fund flow is no reading, not a flow of zero and a calm verdict."""
import json
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
TODAY = datetime.now(timezone.utc).date()


def group(name, usd, end, status="complete_matched_group"):
    return {"name": name, "windows": {"5": {"status": status, "end_date": end.isoformat(), "flow_usd_decimal": str(usd)}}}


def run(complexes):
    wrote = {}
    fake = {"boto3": types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace(put_object=lambda **k: wrote.update({k["Key"]: json.loads(k["Body"])}))),
            "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: ""), "fmp_bankfirst": types.SimpleNamespace(install=lambda: None)}
    old = {k: sys.modules.get(k) for k in fake}
    sys.modules.update(fake)
    ns = {"__name__": "rr"}
    try:
        exec(compile(SRC, "rr", "exec"), ns)
    finally:
        for k, v in old.items():
            sys.modules.pop(k) if v is None else sys.modules.update({k: v})
    ns["_event_study"] = lambda: {"assets": {}, "n_quarters": 0}
    ns["_hist"] = lambda sym, days=0: [((TODAY - timedelta(days=100 - i)).isoformat(), 100.0 + i) for i in range(101)]
    ns["_s3json"] = lambda k, d=None: {"complexes": complexes}
    ns["lambda_handler"]()
    return wrote["data/rebalance-radar.json"]


def test_old_or_missing_flows_are_no_reading():
    for groups in ([], [group("Crypto", 1e9, TODAY - timedelta(days=13))], [group("Crypto", 1e9, TODAY - timedelta(days=1), "partial")]):
        d = run(groups)
        assert d["rotation_risk"]["flag"] is None and d["rotation_risk"]["severity"] == "NO_READING" and d["rotation_risk"]["read"].startswith("No reading")
        assert set(d["window_forensics"]["cross_asset_legs"].values()) == {None} and d["window_forensics"]["status"] == "NO_READING"


def test_recent_flows_are_read_in_the_shape_the_feed_has_now():
    end = TODAY - timedelta(days=1)
    d = run([group("Crypto", "250000000.5", end), group("Semiconductors", -3e9, end), group("Airlines", 9e9, end), group("Retail", 9e9, end), group("Gold", 1e8, end)])
    legs = d["window_forensics"]["cross_asset_legs"]
    assert legs["crypto_5d_usd"] == 250000000 and legs["ai_semis_5d_usd"] == -3e9 and legs["gold_5d_usd"] == 1e8 and legs["bonds_5d_usd"] is None
    assert d["rotation_risk"]["flag"] in (True, False) and d["window_forensics"]["flows_through"] == end.isoformat()


def test_the_quarter_counts_from_the_close_before_it():
    d = run([])
    assert d["version"] == "1.1.0" and "REVERSES" not in json.dumps(d)
    q0 = datetime.fromisoformat(d["calendar"]["window_anchor"]).date().replace(day=1)
    q0 = q0.replace(month=(q0.month - 1) // 3 * 3 + 1)
    base = 100.0 + 100 - (TODAY - q0).days - 1                  # the made-up price rises by one a day
    assert abs(d["qtd_proxies"]["SPY"]["qtd_pct"] - round(100 * (200.0 / base - 1), 1)) < 0.06
