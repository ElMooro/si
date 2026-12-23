"""Today's label names are read, and an ungraded options file is no reading."""
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'shared/tests'))
from ciss_readthrough_test_support import load


def test_mixed_markets_are_a_neutral_reading_not_a_missing_one():
    m = load('justhodl-regime-composite')
    assert m.POLARITY_GLOBAL["DIVERGENT"] == 0 and m.POLARITY_GLOBAL["GLOBAL_BROAD_BEAR"] == -1 and m.POLARITY_GLOBAL["ROW_LED_BULL"] == 1
    assert m.POLARITY_COMMOD["SUBDUED"] == 0
    assert "PRECIOUS_LEADING" not in m.POLARITY_COMMOD          # its meaning for this axis was never decided


def test_ungraded_options_file():
    m = load('justhodl-regime-composite')
    regime, text, vote = m.derive_options_flow({"stats": {"n_tier_a": None}, "summary": {"tier_a": []}})
    assert regime is None and vote is None and text.startswith("No reading")
    assert m.derive_options_flow({"stats": {"n_tier_a": 0}, "summary": {"tier_a": []}})[0] == "LOW_FLOW"
