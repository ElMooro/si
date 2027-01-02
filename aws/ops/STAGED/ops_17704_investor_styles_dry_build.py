#!/usr/bin/env python3
"""ops 17704 - the investor styles' live books built once without writing anything: what each style would hold today, from the closes
bank and the companies' own SEC filings (nothing from the licensed bank is read)."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]


def main():
    from ops_report import report
    import lambda_function as E
    with report("ops_17704_investor_styles_dry_build") as r:
        doc, trades, state = E.seed(r.log, dry=True)
        r.log("as of %s, quality %s" % (doc["as_of"], doc["quality"]))
        for n, d in doc["styles"].items():
            r.log("== %s: %d held, %d orders, %d closed | %s (%s)" % (n, len(d["holdings"]), len(d["orders"]), d["exits_n"], d["note"], d["note_day"]))
            r.log("   mix " + ", ".join("%s %.0f%%" % (k, 100 * v) for k, v in d["mix"].items() if v))
            r.log("   " + "; ".join("%s%s %.0f%% %+.0f%%" % ("-" if h["side"] == "short" else "", h["t"], 100 * h["weight"], 100 * h["result"]) for h in d["holdings"]))
            for h in d["holdings"][:2]:
                r.log("   > %s %s (%s): %s | %s" % (h["t"], h["name"], h["since"], h["why"], h["plan"]))
            for x in d["orders"][:3]:
                r.log("   order %s %s: %s" % (x["do"], x["t"], x["why"]))
            for x in d["exits"][:1]:
                r.log("   exit %s %s %s: %s" % (x["t"], x["out"], x["result"], x["why"]))
            f = d["filing"]
            if f:
                r.log("   13F %s period %s filed %s n %s shared %s" % (f["manager"], f["period"], f["filed"], f["n"], [x["t"] for x in f["shared"]]))
        r.log("board " + "; ".join("%s %d/%d" % (x["t"], len(x["long"]), len(x["short"])) for x in doc["board"][:30]))
        r.log("together %s" % doc["together"])
        bad = [(n, h["t"]) for n, d in doc["styles"].items() for h in d["holdings"] if not h["why"] or "?" in h["why"]]
        r.log("sentences with a hole: %s" % bad[:10])


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print("failed", repr(e))
        sys.exit(1)
