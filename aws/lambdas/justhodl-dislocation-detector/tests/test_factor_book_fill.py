import importlib.util, os, sys, types
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def load():
    import boto3
    ms = types.ModuleType("managed_secret"); ms.managed_secret = lambda *a, **k: "x"
    with mock.patch.dict(sys.modules, {"managed_secret": ms}), mock.patch.object(boto3, "client", lambda *a, **k: None):
        spec = importlib.util.spec_from_file_location("disl", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


def rec(**k):
    return {"sector": "Consumer Defensive", "rev_growth_pct": None, "eps_growth_pct": None, "piotroski": None, "altman_z": None, **k}


def test_blanks_are_filled_and_known_values_kept():
    m = load()
    recs = {"HLF": rec(), "MU": rec(rev_growth_pct=48.8, piotroski=9.0), "BRK.B": rec(sector="Financial Services"), "NEW": rec()}
    book = {"HLF": {"revenue_growth": 0.008892, "eps_growth": -0.1225, "piotroski": 7, "altman_z": 2.5}, "MU": {"revenue_growth": 5.0, "piotroski": 1},
            "BRK-B": {"revenue_growth": 3.4, "altman_z": 0.4}}
    assert m.fill_from_factor_book(recs, book) == 2
    assert recs["HLF"]["rev_growth_pct"] == 0.89 and recs["HLF"]["eps_growth_pct"] == -12.25 and recs["HLF"]["piotroski"] == 7
    assert recs["MU"]["rev_growth_pct"] == 48.8 and recs["MU"]["piotroski"] == 9.0 and "from_factor_book" not in recs["MU"]
    assert recs["BRK.B"]["rev_growth_pct"] == 340.0 and recs["BRK.B"]["altman_z"] is None        # a fraction above 3 is still a fraction
    assert recs["NEW"]["rev_growth_pct"] is None


def test_an_old_or_missing_book_fills_nothing():
    m = load()
    be = types.ModuleType("bank_enrich"); be.manifest = lambda: {"updated_at": "2026-01-01T00:00:00+00:00"}; be.rows = lambda f: [{"symbol": "HLF", "revenue_growth": 1}]
    with mock.patch.dict(sys.modules, {"bank_enrich": be}):
        assert m.factor_book() == {}
        be.manifest = lambda: {}
        assert m.factor_book() == {}
        be.manifest = lambda: {"updated_at": m.datetime.now(m.timezone.utc).isoformat()}
        assert m.factor_book() == {"HLF": {"symbol": "HLF", "revenue_growth": 1}}
