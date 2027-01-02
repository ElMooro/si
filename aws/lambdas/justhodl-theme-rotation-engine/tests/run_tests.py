"""Offline actual theme writer and schema-consumer regressions."""
from pathlib import Path
import sys
import unittest
ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_theme_output_ownership import ThemeOutputOwnershipTests
from test_history_splits import test_a_split_inside_the_window_leaves_the_return_true
if __name__ == "__main__":
    test_a_split_inside_the_window_leaves_the_return_true()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(ThemeOutputOwnershipTests))
    raise SystemExit(0 if result.wasSuccessful() else 1)
