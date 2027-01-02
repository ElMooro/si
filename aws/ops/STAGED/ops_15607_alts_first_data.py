#!/usr/bin/env python3
"""ops 15607 - first data for Altcoins against Bitcoin, written from the runner while the engines wait in the deploy queue (Khalid, 2026-12-22).
Runs the same code the two engines and crypto-history-bank run, once each, and prints what they answered. Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_15607_alts_first_data"
FNS = ("justhodl-crypto-venues", "justhodl-alts-vs-btc", "justhodl-crypto-history-bank")


def one(fn):
    env = dict(os.environ, PYTHONPATH="%s:%s" % (ROOT / "aws" / "lambdas" / fn / "source", ROOT / "aws" / "shared"), AWS_DEFAULT_REGION="us-east-1")
    p = subprocess.run([sys.executable, "-c", "import json, lambda_function as L; print('OUT ' + json.dumps(L.lambda_handler({}, None), default=str))"],
                       env=env, capture_output=True, text=True, timeout=1200)
    out = [x for x in p.stdout.splitlines() if x.startswith("OUT ")]
    return fn, p.returncode, (out[-1][4:] if out else p.stderr[-900:])


def main():
    from ops_report import report
    bad = 0
    with report(NAME) as r:
        with ThreadPoolExecutor(3) as ex:
            for fn, code, text in ex.map(one, FNS):
                try:
                    d = json.loads(text)
                    ok = code == 0 and (d.get("ok") or d.get("sources"))
                except Exception:  # noqa: BLE001
                    ok = False
                bad += not ok
                (r.ok if ok else r.fail)("%s: %s" % (fn, text[:2500]))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
