"""The franc's three-month change says which pair it is, and has one sign in both cases (2026-12-23)."""
import json
import os
import pathlib
import sys
import types
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "aws/lambdas/justhodl-snb-detail/source"), str(ROOT / "aws/shared")]


def run(eur_end):
    """USD/CHF falls 2% in 91 days (a stronger franc); eur_end is the last dollar price of a euro, None = no euro leg."""
    os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
    import boto3
    wrote, real = [], boto3.client
    boto3.client = lambda *a, **k: types.SimpleNamespace(put_object=lambda **kw: wrote.append(kw), get_object=lambda **kw: (_ for _ in ()).throw(KeyError(kw["Key"])))
    saved = {k: sys.modules.get(k) for k in ("lambda_function", "managed_secret", "_fred_shim")}
    sys.modules["managed_secret"] = types.SimpleNamespace(managed_secret=lambda *a, **k: "x")
    sys.modules["_fred_shim"] = types.ModuleType("_fred_shim")
    sys.modules.pop("lambda_function", None)
    try:
        import lambda_function as lf
        days = [(date(2026, 12, 18) - timedelta(days=i)).isoformat() for i in range(400)]
        legs = {"DEXSZUS": [(d, 0.84 if i < 5 else 0.84 / 0.98) for i, d in enumerate(days)],
                "DEXUSEU": [(d, eur_end if i < 5 else 1.10) for i, d in enumerate(days)] if eur_end else []}
        lf.fred = lambda sid, limit=900: legs.get(sid, [(d, 1.0) for d in days])
        lf.lambda_handler({}, None)
    finally:
        boto3.client = real
        for k, v in saved.items():
            sys.modules.pop(k, None)
            if v is not None:
                sys.modules[k] = v
    return json.loads(next(w["Body"] for w in wrote if w["Key"] == "data/snb-detail.json"))["franc_crosses"]


def test_the_change_is_named_for_its_pair():
    x = run(1.10)
    assert x["franc_3m_change_pct"] == x["eur_chf_3m_change_pct"] == -2.0 and x["franc_3m_basis"].startswith("EUR/CHF")
    assert x["momentum"] == "FRANC APPRECIATING" and "against the euro (EUR/CHF -2.0% / 3m)" in x["read"], x["read"]


def test_without_the_euro_leg_the_sign_is_the_same():
    x = run(None)
    assert x["franc_3m_basis"].startswith("USD/CHF") and x["franc_3m_change_pct"] == x["usd_chf_3m_change_pct"] == -2.0
    assert x["momentum"] == "FRANC APPRECIATING" and x["eur_chf_3m_change_pct"] is None


if __name__ == "__main__":
    test_the_change_is_named_for_its_pair(); test_without_the_euro_leg_the_sign_is_the_same(); print("ok")
