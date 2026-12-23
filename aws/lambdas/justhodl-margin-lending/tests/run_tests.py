"""Leverage monitor: consumer credit arrives in millions and is published in billions."""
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


def test_consumer_credit_is_in_billions():
    STORE.docs.clear()
    rows = {"TOTALSL": 5224398.0, "REVOLSL": 1361300.0}
    L.get_fred_series = lambda sid, limit=80: [{"date": "2026-10-01", "value": rows[sid]}] + [{"date": "2025-10-01", "value": rows[sid] / 1.05}] * 12 if sid in rows else []
    L._finra_layer = lambda cap: ({"status": "UNAVAILABLE"}, [])
    L._ofr_hf_layer = lambda: {"status": "UNAVAILABLE"}
    L.lambda_handler({}, None)
    cc = STORE.docs["data/margin-lending.json"]["consumer_credit"]
    assert cc["total_outstanding_b"] == 5224.4 and cc["revolving_outstanding_b"] == 1361.3 and cc["yoy_pct"] == 5.0
    assert cc["interpretation"].startswith("Total $5224B (YoY +5.0%). Revolving $1361B"), cc["interpretation"]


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
