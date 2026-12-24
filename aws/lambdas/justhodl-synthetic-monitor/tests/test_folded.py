"""A page folded into another one is judged by the page it leads to."""
import ast
import re
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
SRC = Path(__file__).resolve().parents[1] / "source" / "lambda_function.py"
sys.path.insert(0, str(ROOT / "scripts"))
TREE = ast.parse(SRC.read_text())
ENV = {"re": re, "time": time, "urllib": urllib, "BASE_URL": "https://x"}
exec(compile(ast.Module(body=[n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name in ("folded_into", "check_page")],
                        type_ignores=[]), "m", "exec"), ENV)
STUB = re.search(r'STUB = """(.*?)"""', (ROOT / "scripts" / "fold_pages.py").read_text(), re.S).group(1) % {
    "label": "Vol desk", "to": "/vol-desk.html?part=vix-curve", "canon": "/vol-desk.html"}


class Answer:
    def __init__(self, body):
        self.body, self.status, self.headers = body.encode(), 200, {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self, n=0):
        return self.body[:n] if n else self.body


def run(monkeypatch, home):
    site = {"https://x/vix-curve.html": STUB, "https://x/vol-desk.html": home}
    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=0: Answer(site[req.full_url]))
    return ENV["check_page"]({"path": "/vix-curve.html", "title": "VIX", "must_contain": ["interp-kit.js"]})


def test_the_real_forward_is_recognised():
    assert ENV["folded_into"](STUB) == "/vol-desk.html" and not ENV["folded_into"]("<html>")
    built = STUB.replace("<head>", "<head>" + "<meta name=x content=y>" * 300)   # what the site build puts in front
    assert ENV["folded_into"](built) == "/vol-desk.html"
    assert not ENV["folded_into"]('<a href="/vol-desk.html?part=vix-curve">an ordinary link</a>')


def test_judged_by_the_page_it_leads_to(monkeypatch):
    good = run(monkeypatch, "<script src=jh-fold.js></script>" + "x" * 2000)
    assert good["ok"] and good["leads_to"] == "/vol-desk.html"
    assert run(monkeypatch, "x" * 900_000 + "<script src=jh-fold.js></script>")["ok"]     # the parts stand at the page's foot
    bad = run(monkeypatch, "x" * 2000)
    assert not bad["ok"] and "leads to /vol-desk.html" in bad["reason"]
