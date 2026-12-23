"""The header, the table and the ranking all read the same list of companies."""
import importlib.util, io, json, sys, types
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC.parents[2] / "shared")]
sys.modules.setdefault("managed_secret", types.SimpleNamespace(managed_secret=lambda *a, **k: ""))
spec = importlib.util.spec_from_file_location("newsvel", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def row(t, day, z=0.1):
    return {"ticker": t, "current_volume": 0.2, "current_date": day, "avg_7d": .2, "avg_30d": .2, "z_score_30d": z, "velocity_pct": 1.0, "velocity_flag": "NORMAL"}


def run(fresh, prior):
    put = {}
    L.REQUEST_INTERVAL_SEC = 0; L.send_telegram = lambda t: False
    L.analyze_ticker = lambda t: row(t, day(1)) if t in fresh else {"ticker": t, "err": "no GDELT data"}
    L.s3 = types.SimpleNamespace(get_object=lambda **k: {"Body": io.BytesIO(json.dumps({"composite_regime": "ATTENTION_NORMAL", "by_ticker": prior}).encode())},
                                 put_object=lambda **k: put.update(json.loads(k["Body"])))
    L.lambda_handler({}, None)
    return put


def day(back):
    return (datetime.now(timezone.utc).date() - timedelta(days=back)).isoformat()


def test_recovered_company_is_in_the_table_too():
    d = run(L.UNIVERSE[:8], {"MSFT": row("MSFT", day(1)), "WMT": row("WMT", day(2)), "MA": row("MA", day(9))})
    with_data = [t for t, r in d["by_ticker"].items() if not r.get("err")]
    assert len(with_data) == d["n_with_data"] and "WMT" in with_data and "MA" not in with_data
    assert d["by_ticker"]["WMT"]["from_prior_cache"] is True and d["n_from_earlier_run"] == 1
    ranked = {r["ticker"] for g in d["ranked"].values() for r in g}
    assert ranked <= set(with_data) and d["composite_regime"] == "ATTENTION_NORMAL"


def test_four_companies_are_no_reading():
    d = run(L.UNIVERSE[:4], {})
    assert d["composite_regime"] == "UNKNOWN" and d["regime_changed_from_prior"] is False
