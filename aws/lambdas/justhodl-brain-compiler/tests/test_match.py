"""A concept written with spaces finds the hyphenated engine that covers it; short words count as whole words."""
import importlib.util, sys, types
from pathlib import Path
sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
SRC = Path(__file__).resolve().parents[1] / "source"
sys.path[:0] = [str(SRC), str(SRC.parents[2] / "shared")]
spec = importlib.util.spec_from_file_location("braincompiler", SRC / "lambda_function.py")
L = importlib.util.module_from_spec(spec); spec.loader.exec_module(L)


def best(concept, reg):
    m = L.match_engines([concept], L.build_index(reg))
    return m[0]["score"] if m else 0


def test_names_and_short_words():
    assert best("term premium", {"justhodl-term-premium": {}}) >= 2
    assert best("oil / energy", {"justhodl-oil-desk": {}}) >= 2
    assert best("oil / energy", {"justhodl-foil-turmoil": {}}) == 0
    assert best("TGA", {"justhodl-x": {"doc": "Tracks the TGA each day"}}) == 1


def test_wide_word_alone_is_not_coverage():
    assert best("SLOOS / lending standards", {"justhodl-margin-lending": {}}) == 1
