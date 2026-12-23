"""Live pulse: the indexes are the indexes, dated, or there is no reading."""
import importlib.util
import io
import json
import pathlib
import sys
import types
from datetime import datetime, timezone

HERE = pathlib.Path(__file__).resolve().parent
sys.dont_write_bytecode = True


class S3:
    def __init__(self):
        self.docs, self.puts = {}, []

    def get_object(self, Bucket=None, Key=None):
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}

    def put_object(self, Bucket=None, Key=None, Body=b"", **_):
        self.puts.append(Key)
        self.docs[Key] = json.loads(Body)


STORE = S3()


def load():
    """The engine's own file with no AWS, no key and no network."""
    fakes = {"boto3": types.SimpleNamespace(client=lambda *a, **k: STORE),
             "managed_secret": types.SimpleNamespace(managed_secret=lambda *a, **k: ""),
             "_fred_shim": types.ModuleType("_fred_shim"), "fmp_bankfirst": types.SimpleNamespace(install=lambda: None),
             "polygon_bankfirst": types.SimpleNamespace(install=lambda: None)}
    kept = {k: sys.modules.get(k) for k in fakes}
    sys.modules.update(fakes)
    try:
        spec = importlib.util.spec_from_file_location("engine_under_test", HERE.parent / "source" / "lambda_function.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in kept.items():
            sys.modules.pop(k, None) if v is None else sys.modules.__setitem__(k, v)


L = load()


NOW = datetime(2026, 12, 22, 21, 30, tzinfo=timezone.utc)
ROOM = {"panels": {"volatility": [{"key": "^MOVE", "last": 86.885, "prev": 86.93, "asof": "2026-12-22"}, {"key": "TLT", "last": 79.9, "asof": "2026-12-22"}]}}
DOC = {"level": 86.9, "change_1d": -0.11, "latest_date": "2026-12-21"}


def test_move_is_the_bond_index_with_its_date():
    q = L.banked_move(ROOM, DOC, NOW)
    assert q["price"] == 86.885 and q["as_of"] == "2026-12-22" and q["source"] == L.WARROOM_KEY
    assert L.banked_move({}, DOC, NOW)["source"] == L.MOVE_KEY
    score, det = L.score_move(q)
    assert score == 30 and det == {"move": 86.885, "source": L.WARROOM_KEY, "as_of": "2026-12-22"}


def test_a_share_price_an_old_close_or_nothing_is_no_reading():
    assert L.banked_move({}, dict(DOC, level=3.36), NOW) is None
    assert L.banked_move({}, dict(DOC, latest_date="2026-12-10"), NOW) is None
    assert L.banked_move({}, dict(DOC, latest_date=None), NOW) is None and L.banked_move(None, None, NOW) is None
    assert L.score_move(None) == (None, {})


def test_vix_live_first_then_the_banked_close():
    curve = {"data_date": "2026-12-21", "current": {"vix9d": 14.83, "vix": 17.0}, "day_over_day": {"vix_change": -0.39}}
    L.fmp_quote = lambda s: {"symbol": s, "price": 17.11, "prev_close": 17.0}
    assert L.live_or_banked("vix", "^VIX", lambda: 1 / 0)["source"] == "live quote"
    L.fmp_quote = lambda s: None
    score, det = L.score_vix(L.live_or_banked("vix", "^VIX", lambda: L.banked_vix(curve, NOW)))
    assert score == 40 and det["vix"] == 17.0 and det["delta"] is None and det["as_of"] == "2026-12-21"
    assert L.banked_vix(dict(curve, data_date="2026-12-22"), NOW)["prev_close"] == 17.39


def test_the_index_symbols_are_asked_for_and_move_never_is():
    STORE.docs.clear()
    asked, today = [], datetime.now(timezone.utc).date().isoformat()
    STORE.docs[L.WARROOM_KEY] = {"panels": {"volatility": [{"key": "^MOVE", "last": 86.885, "prev": 86.93, "asof": today}]}}
    L.fmp_quote = lambda s: asked.append(s) or {"SPY": {"price": 728.67, "prev_close": 731.48, "day_low": 724.55, "day_high": 729.05},
                                                "^VIX": {"price": 17.11, "prev_close": 17.0}, "DX-Y.NYB": {"price": 106.13, "prev_close": 106.15}}.get(s)
    sys.modules["gsi_authority"] = types.SimpleNamespace(decision_view=lambda d: {})
    L.lambda_handler({}, None)
    out = STORE.docs[L.OUT_KEY]
    assert asked == ["SPY", "^VIX", "DX-Y.NYB"] and out["components_missing"] == [] and out["version"] == L.VERSION
    assert {c["name"]: c["score"] for c in out["components"]}["move"] == 30 and "%%" not in out["methodology"]


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f()
            print("PASS", n)
        except Exception as exc:  # noqa: BLE001
            failed += 1
            print("FAIL", n, repr(exc))
    print("%d/%d passed" % (len(tests) - failed, len(tests)))
    sys.exit(1 if failed else 0)
