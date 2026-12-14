"""Provider-flow decision boundary regression and the S&P 500 members read; no AWS calls."""
from pathlib import Path
import sys,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[4]/"tests"))
from provider_flow_test_support import FlowBoundaries


class Sp500Members(unittest.TestCase):
    """data/sp500.json members is {ticker: [fields...]} (justhodl-sp500); 2.2.2 read that as no members."""

    @classmethod
    def setUpClass(cls):
        here = Path(__file__).resolve().parents[1]
        sys.path.insert(0, str(here / "source"))
        sys.path.insert(0, str(here.parents[1] / "shared"))
        import lambda_function
        cls.read = staticmethod(lambda_function.sp500_members)

    def test_members_block_keyed_by_ticker(self):
        self.assertEqual(self.read({"members": {"aapl": [1, 2], "MSFT": [3, 4], "": [5]}}), {"AAPL", "MSFT"})

    def test_older_list_layouts(self):
        self.assertEqual(self.read({"members": [{"ticker": "nvda"}, {"symbol": "AMZN"}, ["goog", 1], "x", None]}),
                         {"NVDA", "AMZN", "GOOG"})

    def test_nothing_published(self):
        self.assertEqual(self.read({}), set())
        self.assertEqual(self.read(None), set())


if __name__ == "__main__":
    suite = unittest.TestSuite()
    for case in (FlowBoundaries, Sp500Members):
        suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(case))
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful():raise SystemExit(1)
