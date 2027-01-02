"""Global tide: the risk dial reads the VIX, never the 9-day VIX."""
import importlib.util
import io
import json
import pathlib
import sys
import types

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


def run(curve):
    STORE.docs.clear()
    STORE.docs["data/vix-curve.json"] = curve
    STORE.docs["data/ecb-detail.json"] = {"ecb_injection_score": -2}
    L.fred = lambda *a, **k: []
    L._tg = lambda *a: None
    L.lambda_handler({}, None)
    return STORE.docs["data/global-tide.json"]


def test_the_vix_itself():
    risk = run({"current": {"vix9d": 14.83, "vix": 17.0, "vix3m": 19.89}})["risk"]
    assert risk["components"] == ["VIX 17"] and risk["global_risk_0_100"] == 25.0


def test_no_vix_no_reading():
    risk = run({"current": {"vix9d": 14.83}})["risk"]
    assert risk["components"] == [] and risk["global_risk_0_100"] is None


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
