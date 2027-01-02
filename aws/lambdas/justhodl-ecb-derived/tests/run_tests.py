"""Offline output ownership regression checks."""
from pathlib import Path
import sys
import unittest
ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tests"))
from test_engine_output_ownership import OutputOwnershipTests
if __name__ == "__main__":
    suite = unittest.TestSuite(OutputOwnershipTests(name) for name in ['test_ecb_stress_calculation_keeps_owned_data_without_base_rmw'])
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    import subprocess
    current = subprocess.call([sys.executable, str(Path(__file__).resolve().parent / "test_current_inputs.py")])
    raise SystemExit(0 if result.wasSuccessful() and current == 0 else 1)
