import importlib.util, json, os, sys, types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def test_month_old_price_targets_are_set_aside_not_shown():
    import boto3
    stubs = {n: types.ModuleType(n) for n in ("managed_secret", "anthropic_shim", "jh_pass", "fmp_bankfirst")}
    stubs["managed_secret"].managed_secret = lambda *a, **k: "x"; stubs["fmp_bankfirst"].install = lambda: None
    with mock.patch.dict(sys.modules, stubs), mock.patch.object(boto3, "client", lambda *a, **k: None):
        spec = importlib.util.spec_from_file_location("dislai", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    now = datetime.now(timezone.utc)
    docs = {"data/dislocations.json": {"buy_the_laggard": []},
            "data/dislocation-ai.json": {"by_ticker": {"MU": {"generated_at": "2026-08-06T15:17:29+00:00", "price_target_12m": 1485},
                                                          "HLF": {"generated_at": (now - timedelta(days=3)).isoformat(), "theme": "Food"}},
                                           "out_of_date": {"OLD": {"generated_at": "2026-06-04T00:00:00+00:00"}}}}
    m.read_json = lambda k, default=None: docs.get(k, default)
    puts = []
    m.s3 = types.SimpleNamespace(put_object=lambda **k: puts.append(json.loads(k["Body"])))
    m.lambda_handler()
    out = puts[0]
    assert list(out["by_ticker"]) == ["HLF"] and set(out["out_of_date"]) == {"MU", "OLD"} and out["status"] == "ok" and out["by_theme"] == {"Food": ["HLF"]}
    docs["data/dislocation-ai.json"]["by_ticker"].pop("HLF")
    m.lambda_handler()
    assert puts[1]["by_ticker"] == {} and puts[1]["status"].startswith("no reading") and "2026-08-06" in puts[1]["status"]
