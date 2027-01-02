"""A position with no shares left is closed; no network, no AWS."""
import importlib.util
import io
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "shared"))


def load(name, items=(), objects=None):
    class S3:
        def __init__(self): self.objects = dict(objects or {})
        def get_object(self, Bucket, Key): return {"Body": io.BytesIO(self.objects[Key])}
        def put_object(self, Bucket, Key, Body, **kw): self.objects[Key] = Body
    s3 = S3()
    boto = types.ModuleType("boto3")
    boto.client = lambda *a, **k: s3
    boto.resource = lambda *a, **k: types.SimpleNamespace(Table=lambda n: types.SimpleNamespace(scan=lambda **kw: {"Items": list(items)}))
    sys.modules["boto3"] = boto
    secret = types.ModuleType("managed_secret"); secret.managed_secret = lambda *a, **k: ""
    sys.modules["managed_secret"] = secret
    spec = importlib.util.spec_from_file_location(name, HERE.parent / "source/lambda_function.py")
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m, s3


def _pos(t, total, left, pnl):
    return {"ticker": t, "entry_price": 100, "shares_total": total, "shares_remaining": left, "realized_pnl_usd": pnl, "status": "OPEN",
            "exits": [{"type": "STOP_BREACHED", "date": "2026-09-21", "pnl_usd": pnl}] if left < total else []}


def test_a_sold_out_position_leaves_the_open_list_with_its_own_date():
    m, _ = load("pnl")
    book = {"open_positions": [_pos("META", 7, 0, -467.88), _pos("CVX", 14, 10, 16.12), _pos("NEW", 5, 5, 0)], "closed_positions": []}
    m.execute_exits(book, {}, {})
    assert [p["ticker"] for p in book["open_positions"]] == ["CVX", "NEW"]
    assert [(p["ticker"], p["status"], p["close_date"]) for p in book["closed_positions"]] == [("META", "CLOSED", "2026-09-21")]
    s = m.compute_stats(book)
    assert (s["n_open"], s["n_closed"], s["n_losers"], s["win_rate_pct"], s["total_realized_usd"]) == (2, 1, 1, 0.0, -451.76)


if __name__ == "__main__":
    for n, f in sorted(globals().items()):
        if n.startswith("test_") and callable(f):
            f(); print("ok", n)
