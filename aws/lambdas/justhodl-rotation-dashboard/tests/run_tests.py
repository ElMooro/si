"""Cash is a bill fund with its interest in, and assets are measured the same way (2026-12-23)."""
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "source"))


class _Any:
    def __getattr__(self, name):
        return _Any()

    def __call__(self, *a, **k):
        return _Any()


sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: _Any(), resource=lambda *a, **k: _Any())
sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "test")
sys.modules.pop("lambda_function", None)
import lambda_function as L  # noqa: E402


import gzip as _gz
import io
from datetime import date, timedelta

DAYS = [(date(2026, 12, 22) - timedelta(days=299 - i)).isoformat() for i in range(300)]


def bank(rate, end=None):
    rows = [[d, 90 * (1 + rate) ** (i / 252)] for i, d in enumerate(DAYS)]
    return _gz.compress(json.dumps({"rows": rows if end is None else rows[:end]}).encode())


class S3:
    def __init__(self, docs):
        self.docs = docs

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.docs[Key])}


def run(docs):
    L.s3 = S3({L.TOTAL_RETURN_BANK % t: b for t, b in docs.items()})
    flat = lambda g: [(d, 100 * (1 + g) ** (i / 252)) for i, d in enumerate(DAYS)]
    L.UNIVERSE = [("SPY", "US", "equity_us"), ("LQD", "Credit", "credit_ig"), ("CPER", "Copper", "commodity"), ("BIL", "Bills", "cash")]
    hist = {"SPY": flat(0.03), "LQD": flat(0.01), "CPER": flat(0.02), "BIL": flat(0.0)}
    rows, eligible, _, _ = L.layer34(hist, {}, {}, {}, {})
    return {r["ticker"]: r["trend_gate"] for r in rows}


def test_cash_includes_its_interest():
    g = run({"BIL": bank(0.043), "SPY": bank(0.045), "LQD": bank(0.055)})
    assert g["SPY"]["cash_12m_pct"] == 4.3 and g["LQD"]["ret_12m_pct"] == 5.5 and g["LQD"]["eligible"]
    assert g["CPER"]["ret_12m_basis"] == "price only" and not g["CPER"]["eligible"] and g["CPER"]["excess_vs_cash_pp"] == -2.3


def test_unread_cash_is_no_pass():
    for docs in ({"SPY": bank(0.2)}, {"SPY": bank(0.2), "BIL": bank(0.043, end=280)}):
        g = run(docs)
        assert g["SPY"]["cash_12m_pct"] is None and g["SPY"]["excess_vs_cash_pp"] is None and not g["SPY"]["eligible"]
        assert "could not be read" in g["SPY"]["fail_reasons"][0]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
