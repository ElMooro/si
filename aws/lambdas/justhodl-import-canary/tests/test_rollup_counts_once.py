"""The industry rollup counts each imported dollar once (October 2026 figures of data/import-canary.json)."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def load():
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    ns = {}
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "roll_industries"], type_ignores=[]), str(SRC), "exec"), ns)
    return ns["roll_industries"]


def line(code, level, yoy, industry="Semiconductor Equipment"):
    return {"code": code, "level": level, "yoy_pct": yoy, "industry": industry}


def test_a_six_digit_line_inside_a_four_digit_line_is_not_added():
    got = load()([line("8486", 2645017325.0, 214.84), line("848620", 1543762162.0, 348.4)])
    assert got == [{"industry": "Semiconductor Equipment", "import_yoy_pct": 214.84, "import_usd_mo": 2645017325.0, "n_lines": 1, "codes": ["8486"], "codes_within": ["848620"]}]


def test_it_counts_when_the_wider_line_has_no_figure():
    got = load()([line("8486", None, None), line("848620", 100.0, 10.0), line("8479", 50.0, 1.0, "Industrial Machinery")])
    assert [(r["industry"], r["import_usd_mo"], r["codes"]) for r in got] == [("Semiconductor Equipment", 100.0, ["848620"]), ("Industrial Machinery", 50.0, ["8479"])]


if __name__ == "__main__":
    test_a_six_digit_line_inside_a_four_digit_line_is_not_added(); test_it_counts_when_the_wider_line_has_no_figure(); print("ok")
