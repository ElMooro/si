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



def test_old_order_books_are_no_catalyst():
    import datetime as dt, json
    M = boot("justhodl-catalyst")
    now = dt.datetime.now(dt.timezone.utc).date()
    new, old = (now - dt.timedelta(days=80)).isoformat(), "2020-06-30"
    held = {}
    M.s3 = types.SimpleNamespace(put_object=lambda **k: held.update(json.loads(k["Body"])))
    book = {"AMZN": {"rpo_yoy": 63.3, "rpo_asof": old, "eps_qoq": 40.0, "eps_yoy": 10.0, "eps_asof": old}, "ORCL": {"rpo_yoy": 63.3, "rpo_asof": new, "eps_qoq": 40.0, "eps_yoy": 10.0, "eps_asof": new}}
    M.s3_json = lambda k: {"by_ticker": book} if k == "data/backlog.json" else None
    M.lambda_handler()
    assert "AMZN" not in held["by_ticker"] and [c["class"] for c in held["by_ticker"]["ORCL"]["catalysts"]] == ["MAJOR_BACKLOG", "EARNINGS_INFLECTION"]

