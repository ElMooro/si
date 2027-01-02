#!/usr/bin/env python3
"""The watchlist barometers' own tests; the daily run writes nothing unless they pass."""
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.exit(0 if unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.discover(str(HERE / "tests"), "test_*.py")).wasSuccessful() else 1)
