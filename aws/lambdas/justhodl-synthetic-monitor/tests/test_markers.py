"""Every marker the monitor looks for is really in the page file it checks."""
import ast
from pathlib import Path
ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"


def test_markers_are_in_the_pages():
    tree = ast.parse(SRC.read_text())
    pages = next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign) and n.targets[0].id == "PAGES")
    for p in pages:
        body = (ROOT / (p["path"].strip("/") or "index.html")).read_text(errors="replace")[:200_000].lower()
        assert [m for m in p["must_contain"] if m.lower() not in body] == [], p["path"]
