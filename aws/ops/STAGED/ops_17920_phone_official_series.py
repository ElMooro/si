#!/usr/bin/env python3
"""ops 17920 - read only: does every FRED series the phone's calendar falls back on answer, and up to which day. Dates only, no writes."""
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def main():
    import lambda_function as F
    ids = sorted(set(re.findall(r"\['([A-Z0-9]+)', '[vdmy]'", (ROOT / "mobile/ui/src/lib/official.js").read_text())))

    def one(i):
        try:
            p = F.fred(i)
            return f"{i} {p[-1][0]} {len(p)}"
        except Exception as e:  # noqa: BLE001
            return f"{i} NOT READ {type(e).__name__}"
    with ThreadPoolExecutor(6) as ex:
        print("\n".join(ex.map(one, ids)))


if __name__ == "__main__":
    main()
