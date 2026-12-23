"""Fields named _bil hold billions (BEA answers in millions)."""
import ast
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_bea_agent.py").read_text(encoding="utf-8")
ENV = {}
exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "bil"],
                        type_ignores=[]), "n", "exec"), ENV)


class Billions(unittest.TestCase):
    def test_personal_income(self):
        self.assertEqual(ENV["bil"](28017797.0), 28017.8)
        self.assertIsNone(ENV["bil"](None))

    def test_every_bil_field_is_converted(self):
        import re
        for value in re.findall(r'"\w+_bil": ([^,}]+)', SRC):
            self.assertTrue(value.startswith("bil("), value)


if __name__ == "__main__":
    unittest.main()
