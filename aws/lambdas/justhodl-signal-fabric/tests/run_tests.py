"""Run the real holdings consumer and feature-bus exclusion regressions, and the by-reference tests (2.3;
dry run ops 7211: every field a reader uses identical to 2.2, documents at a quarter of the bound), and the
adapter tests (2.4; dry run ops 7216: 626 tickers where 2.3 saw 269, nothing 2.3 published changed)."""
from pathlib import Path
import sys
import unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'aws/shared'),str(ROOT/'aws/shared/tests')]
if __name__=='__main__':
    suite=unittest.TestSuite(unittest.TestLoader().discover(str(ROOT/'aws/shared/tests'),pattern=name) for name in ('test_holdings_authority.py','test_compound_fabric_context.py','test_fabric_numeric.py'))
    suite.addTests(unittest.TestLoader().discover(str(Path(__file__).resolve().parent),pattern='test_by_reference.py'))
    suite.addTests(unittest.TestLoader().discover(str(Path(__file__).resolve().parent),pattern='test_adapters_today.py'))
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
