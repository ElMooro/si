"""One price line under two codes is one row (figures of data/ppi-acceleration.json, 2026-12-23)."""
import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def load():
    tree = ast.parse(SRC.read_text(encoding="utf-8"))
    ns = {}
    exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "drop_repeats"], type_ignores=[]), str(SRC), "exec"), ns)
    return ns["drop_repeats"]


def row(sid, level, yoy, prior=27.19, m3=60.0, z=4.2):
    return {"series_id": sid, "period": "2026-11-01", "level": level, "yoy_pct": yoy, "prior_yoy_pct": prior, "m3_ann_pct": m3, "z_vs_own_history": z}


def test_the_same_line_is_kept_once_even_on_another_index_base():
    rows, gone = load()([row("PCU33443344", 88.937, 46.14), row("PCU3344133441", 88.953, 46.14), row("PCU331410331410", 274.076, 37.73), row("PCU3314133141", 696.246, 37.73), row("PCU211211", 220.148, 33.58), row("PCU21112111", 220.496, 33.79)])
    assert sorted(r["series_id"] for r in rows) == ["PCU21112111", "PCU211211", "PCU331410331410", "PCU3344133441"]
    assert sorted(gone) == ["PCU3314133141", "PCU33443344"] and next(r for r in rows if r["series_id"] == "PCU3344133441")["also_listed_as"] == ["PCU33443344"]


def test_lines_without_rates_are_never_merged():
    rows, gone = load()([row("A1", 1.0, None, None, None, None), row("B1", 1.0, None, None, None, None)])
    assert len(rows) == 2 and gone == []


if __name__ == "__main__":
    test_the_same_line_is_kept_once_even_on_another_index_base(); test_lines_without_rates_are_never_merged(); print("ok")
