"""The exponential average gives the new close weight 2/(n+1); until 2026-12-23 the two weights were swapped."""
import importlib.util, os, sys, unittest
HERE = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
spec = importlib.util.spec_from_file_location("katlin_average", os.path.join(HERE, "..", "source", "lambda_function.py"))
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)


class Average(unittest.TestCase):
    def test_a_jump_is_taken_in_slowly(self):
        self.assertAlmostEqual(m.ema_last([100.0] * 200 + [200.0], 200), 100 + 100 * 2 / 201)
        self.assertAlmostEqual(m.ema_last([1.0, 2.0, 3.0, 7.0], 3), 2 + 0.5 * 5)
        self.assertEqual(m.ema_series([1.0], 3), [])


if __name__ == "__main__":
    unittest.main()
