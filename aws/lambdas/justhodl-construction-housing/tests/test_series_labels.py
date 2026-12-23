"""Labels and units of four FRED series say what FRED publishes under the id (2026-12-23: vacant homes in thousands were
shown as a 15,812% rate, existing homes were called new, and homes were called thousands of homes)."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def series():
    for n in ast.parse(SRC.read_text(encoding="utf-8")).body:
        if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "SERIES":
            return {row[0]: row for row in ast.literal_eval(n.value)}


def test_labels_and_units():
    s = series()
    assert s["EVACANTUSQ176N"][1:3] == ("Vacant Homes", "thousands")
    assert s["HOSINVUSM495N"][1:3] == ("Existing Home Inventory", "units")
    assert s["HOSMEDUSM052N"][1:3] == ("Median Existing Home Price", "$")
    assert s["HSFINVUSM495N"][1:3] == ("Existing SF Home Inventory", "units")
    assert len({row[1] for row in s.values()}) == len(s) == 24


if __name__ == "__main__":
    test_labels_and_units(); print("ok")
