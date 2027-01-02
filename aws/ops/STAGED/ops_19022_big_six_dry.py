"""ops 19022 - read only: the new readers for the UK, Canada, Korea and India, tried on the live offices. Writes nothing."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source")]
NAME = "ops_19022_big_six_dry"


def main():
    import yearly_rows as Y
    import yearly_web as W
    from ops_report import report
    with report(NAME) as rep:
        n = 0
        for k, f in (("GB.ppi", lambda: W.ons(json.loads(W.get(W.ONS)))), ("CA.ppi", lambda: W.statcan(json.loads(W.get_bytes(W.STATCAN, [{"vectorId": 1230995983, "latestN": 40}])))), ("KR.ppi", W.korea), ("IN.ppi", W.india)):
            try:
                o = f()
                n += bool(o)
                print("d", k, o[-3:], "yearly", [[a, round(b, 2)] for a, b in Y.changes(o, "calc")[-7:]])
            except Exception as e:
                print("d", k, type(e).__name__, str(e)[:1700])
        rep.kv(read=n)
    print("GREEN")


if __name__ == "__main__":
    main()
