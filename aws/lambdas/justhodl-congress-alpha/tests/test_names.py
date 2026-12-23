"""One senator, one row: names cut before the surname are completed only where a single senator fits."""
import json, pathlib, sys, types

ROOT = pathlib.Path(__file__).resolve().parents[4]
SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
sys.path[:0] = [str(ROOT / "aws/shared")]


def load(calendar=None):
    """The engine with no AWS and no network."""
    names = ("boto3", "boto3.dynamodb", "boto3.dynamodb.conditions", "managed_secret", "polygon_bankfirst", "fmp_bankfirst", "signals_emit")
    kept = {n: sys.modules.get(n) for n in names}
    body = json.dumps(calendar or {}).encode()
    client = types.SimpleNamespace(get_object=lambda **k: {"Body": types.SimpleNamespace(read=lambda: body)},
                                   put_object=lambda **k: None)
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: client
    boto3.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: None)
    cond = types.ModuleType("boto3.dynamodb.conditions")
    cond.Attr = None
    sys.modules.update({"boto3.dynamodb": types.ModuleType("boto3.dynamodb"), "boto3.dynamodb.conditions": cond})
    ms = types.ModuleType("managed_secret")
    ms.managed_secret = lambda *a, **k: "test"
    shim = types.ModuleType("shim")
    shim.install = lambda: None
    shim.log_signal = lambda *a, **k: True
    shim.yprice = lambda t: None
    sys.modules.update(boto3=boto3, managed_secret=ms, polygon_bankfirst=shim, fmp_bankfirst=shim, signals_emit=shim)
    try:
        ns = types.ModuleType("engine")
        ns.__file__ = str(SRC)
        exec(compile(SRC.read_text(encoding="utf-8"), str(SRC), "exec"), ns.__dict__)
        return ns
    finally:
        for n, m in kept.items():
            if m is None:
                sys.modules.pop(n, None)
            else:
                sys.modules[n] = m


def test_cut_names_join_the_full_ones():
    m = load()
    item = lambda f, x: {"metadata": {"filer": f}, "outcomes": {"day_21": {"excess_return_pct": x}}}
    tbl = types.SimpleNamespace(scan=lambda **k: {"Items": [item("Sheldon", 2), item("Sheldon Whitehouse", -1), item("John", 1), item("John Boozman", 1)]})
    m.Attr = lambda n: types.SimpleNamespace(eq=lambda v: None)
    got = {r["filer"]: r["n_scored"] for r in m.build_skill(tbl)}
    assert got == {"Sheldon Whitehouse": 2, "John": 1, "John Boozman": 1}
