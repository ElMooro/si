"""Indeed's file holds all postings and new postings under one column; only all postings are kept."""
import ast
import csv
import io
import unittest
from pathlib import Path

SRC = (Path(__file__).resolve().parents[1] / "source/lambda_function.py").read_text(encoding="utf-8")
FN = [n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name == "leg_indeed"]


class Indeed(unittest.TestCase):
    def test_one_reading_a_day(self):
        head = "date,jobcountry,indeed_job_postings_index_SA,indeed_job_postings_index_NSA,variable\n"
        days = ["2026-%02d-%02d" % (m, d) for m in range(1, 6) for d in range(1, 29)]
        txt = head + "".join("%s,US,107,1,total postings\n" % d for d in days) + "".join("%s,US,81,1,new postings\n" % d for d in days)
        env = {"csv": csv, "io": io, "http_get": lambda *a: txt.encode(), "land": lambda *a, **k: k.get("series")}
        exec(compile(ast.Module(body=FN, type_ignores=[]), "n", "exec"), env)
        se = env["leg_indeed"]()
        self.assertEqual(len(se), len(days))
        self.assertEqual({o["value"] for o in se}, {107.0})


if __name__ == "__main__":
    unittest.main()
