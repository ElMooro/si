"""Far below normal is as unusual as far above, and a panel whose members cancel has no reading."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("wlengines", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def test_both_tails_are_extreme():
    v = [x / 100 for x in range(-200, 201)]
    assert L.extremeness_pctile(v, -2.0) == 100.0 and L.extremeness_pctile(v, 2.0) == 100.0
    assert L.extremeness_pctile(v, 0.0) < 1


def test_mirror_members_have_no_reading():
    assert L.extremeness_pctile([1e-7, -2e-7, 0.0] * 50, 1e-7) is None and L.extremeness_pctile([1.0, 2.0], None) is None
