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


def test_without_an_earlier_snapshot_nobody_joins():
    M = boot("justhodl-russell-recon-frontrun")
    big = {"S%d" % i: i for i in range(3000)}
    assert "0 companies" in M.comparison_problem([{}] * 3500, {}) and "978" in M.comparison_problem([{}] * 978, big) and M.comparison_problem([{}] * 3500, big) is None
