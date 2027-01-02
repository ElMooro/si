"""No network, no AWS."""
import importlib.util, os, sys, types
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..")


def boot(name):
    sys.path.insert(0, os.path.join(ROOT, "aws/shared"))
    had = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: types.SimpleNamespace())
    try:
        spec = importlib.util.spec_from_file_location("under_test_" + name.replace("-", "_"), os.path.join(ROOT, "aws/lambdas", name, "source/lambda_function.py"))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        if had is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = had
    return m



M = boot("justhodl-index-recon")


def test_the_next_date_is_never_past():
    d = M.date
    assert M.next_reconstitution(d(2026, 12, 23)) == d(2027, 6, 25)
    assert M.next_reconstitution(d(2026, 6, 26)) == d(2026, 6, 26) and M.next_reconstitution(d(2026, 6, 27)) == d(2026, 12, 11)


def test_the_flow_is_the_measured_share_of_the_funds():
    import io, json
    doc = {"tickers": ["IWM", "SPY"], "cols": {"aum_usd_m": [72000.0, 700000.0]}}
    M.s3 = types.SimpleNamespace(get_object=lambda **k: {"Body": io.BytesIO(json.dumps(doc).encode())})
    aum, funds = M.r2000_tracking_assets()
    assert aum == 7.2e10 and funds == ["IWM"]
    score, days, flow = M.flow_edge(9e9, 1e8, aum, 3.6e12, 0.5)
    assert flow == 180.0 and days == 1.8 and 0 < score < 100
    M.s3 = types.SimpleNamespace(get_object=lambda **k: (_ for _ in ()).throw(KeyError("gone")))
    assert M.r2000_tracking_assets() == (None, [])
    score, days, flow = M.flow_edge(9e9, 1e8, None, 3.6e12, 0.6)
    assert flow is None and days is None and 0 < score <= 100


def test_partnerships_and_second_classes_are_no_candidates():
    for s, n in (("EPD", "Enterprise Products Partners L.P."), ("MPLX", "MPLX LP"), ("ET", "Energy Transfer LP"), ("BRK-A", "Berkshire Hathaway Inc.")):
        assert not M.sp500_type_ok({"symbol": s, "name": n}), s
    assert M.sp500_type_ok({"symbol": "SNOW", "name": "Snowflake Inc."})


def test_a_refused_screener_keeps_the_last_reading():
    import io, json
    wrote = []
    m = boot("justhodl-index-recon")
    m.fetch_universe = lambda: [{"market_cap": 1.0}] * 1383
    for doc, kept in (({"generated_at": "2026-12-23T14:11:00+00:00", "headline": "x"}, True), ({"ok": False, "generated_at": "x"}, False)):
        m.s3 = types.SimpleNamespace(get_object=lambda **k: {"Body": io.BytesIO(json.dumps(doc).encode())}, put_object=lambda **k: wrote.append(k["Key"]))
        out = json.loads(m.lambda_handler({}, None)["body"])
        assert out["ok"] is False and out["kept_last_reading"] is kept
    assert wrote == [m.OUT_KEY]
