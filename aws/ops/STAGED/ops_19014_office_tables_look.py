"""ops 19014 - read only: how Hong Kong's retail table marks its yearly change, and all the office readers together. Writes nothing."""
import json
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19014_office_tables_look"


def main():
    import yearly_rows as Y
    import yearly_web as W
    from ops_report import report
    with report(NAME) as rep:
        rows = json.loads(W.get(W.HK % "620-67002"))["dataSet"]
        print("hkr", Counter((r.get("freq"), r.get("sv"), r.get("svDesc")) for r in rows))
        print("hkr", [r for r in rows if str(r.get("period")) == "202610" and r.get("OUTLET_TYPE") == ""][:6])
        names = {p[1] for s in list(Y.OFFICE) + list(Y.WORKED) for p in Y.plans(s)}
        have, bad = W.read(names, 2026)
        for n in sorted(names):
            print("n", n, (have.get(n) or [])[-3:])
        print("bad", bad)
        rep.kv(read=len(have), missing=len(names) - len(have))
    print("GREEN")


if __name__ == "__main__":
    main()
