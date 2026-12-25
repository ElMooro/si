#!/usr/bin/env python3
"""Puts aws/shared/direct_stand_in.py into engines that ask FRED over urllib: one guarded import after the docstring and any
`from __future__` lines, before everything else (so an engine's own FRED helper wraps it, not the other way round).
FRED is still asked first.  usage: install_stand_in.py list | apply <engine> ..."""
import ast
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LAMBDAS = ROOT / "aws" / "lambdas"
MARK = "import direct_stand_in"
BLOCK = '''try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
'''
ASKS = ("api.stlouisfed.org", "fredgraph.csv")
# banks of FRED's own answers, probes of FRED itself and engines that keep the original answer as evidence stay FRED only
NEVER = {"justhodl-direct-sources", "justhodl-provider-catalog", "justhodl-provider-coverage", "justhodl-daily-report-v3", "justhodl-auction-crisis-detector",
         # their complete source is pinned byte for byte by reviewed tests; the chart directory reads the direct copy itself
         "justhodl-symdir", "justhodl-financial-secretary", "justhodl-crypto-cycle-risk", "justhodl-brain-sync", "justhodl-global-business-cycle",
         # their own older tests already fail on main, which holds back every release that touches them (Dec 25)
         "justhodl-crisis-composite", "justhodl-global-stress", "justhodl-liquidity-inflection", "justhodl-tic-flows"}


def retired():
    d = json.loads((ROOT / "config" / "retired-engines.json").read_text())
    t = json.dumps([v for k, v in d.items() if k.startswith(("switched_off", "deleted"))])
    return set(re.findall(r'"(justhodl-[a-z0-9\-]+|[a-z0-9\-]+)"', t))


def engines():
    out, gone = [], retired()
    for d in sorted(LAMBDAS.iterdir()):
        p = d / "source" / "lambda_function.py"
        if not p.exists() or d.name in NEVER or d.name in gone:
            continue
        code = "\n".join(f.read_text(errors="ignore") for f in (d / "source").rglob("*.py") if f.name != "_fred_shim.py")
        if any(a in code for a in ASKS) and "urlopen" in code + ("urlopen" if "import _fred_shim" in code else ""):
            out.append(d.name)
    return out


def apply(engine):
    p = LAMBDAS / engine / "source" / "lambda_function.py"
    src = p.read_text(encoding="utf-8")
    if MARK in src:
        return False
    line, body, i = 0, ast.parse(src).body, 0
    if body and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0], "value", None), ast.Constant) and isinstance(body[0].value.value, str):
        line, i = body[0].end_lineno, 1
    while i < len(body) and isinstance(body[i], ast.ImportFrom) and body[i].module == "__future__":
        line, i = body[i].end_lineno, i + 1
    ls = src.splitlines(keepends=True)
    out = "".join(ls[:line] + [BLOCK] + ls[line:])
    ast.parse(out)
    p.write_text(out, encoding="utf-8")
    return True


if __name__ == "__main__":
    if sys.argv[1] == "list":
        print("\n".join(engines()))
    else:
        done = [e for e in sys.argv[2:] if apply(e)]
        print(json.dumps({"installed": len(done), "already": len(sys.argv) - 2 - len(done)}))
