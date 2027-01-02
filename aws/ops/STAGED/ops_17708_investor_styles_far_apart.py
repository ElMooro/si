#!/usr/bin/env python3
"""ops 17708 - why some companies' ratios in the famous investors engine differ from the factor book's (read-only).

For names flagged by ops 17705 it prints the last six quarters as this engine reads them from the companies' SEC filings, their
sums, and the factor book's own ratios.  Changes nothing."""
from datetime import date
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
NAME = "ops_17708_investor_styles_far_apart"
WHO = ["GOOG", "KR", "TSCO", "HRL", "RYN", "BXP", "SWKS", "INTC", "GILD", "TMUS", "CRM", "URI", "APD", "GM", "PANW", "EE", "WSM"]


def main():
    from ops_report import report
    import lambda_function as E
    import is_facts as X
    import bank_enrich
    with report(NAME) as r:
        book = {x["symbol"]: x for x in bank_enrich.rows(["symbol", "pe", "ev_ebitda", "mcap"])}
        n = lambda v: None if v is None else round(v / 1e6)  # noqa: E731
        for t in WHO:
            f = E.get_json(E.SEC % t)
            if not f:
                r.log("%s: no history" % t)
                continue
            Y, Q = X.rows_sec(f)
            b = book.get(t) or {}
            m = X.measures(Y, Q, date.today().isoformat(), b.get("mcap") or 1, "Technology")
            r.log("%s here pe %s ev/ebitda %s | book pe %s ev/ebitda %s mcap %s | year %s ni %s ebitda %s" % (
                t, round(m.get("pe") or 0, 1), round(m.get("ev_ebitda") or 0, 1), b.get("pe"), b.get("ev_ebitda"), n(b.get("mcap")), Y[-1]["end"] if Y else None, n(Y[-1]["ni"]) if Y else None, n(Y[-1]["ebitda"]) if Y else None))
            r.log("   " + " | ".join("%s ni %s ebit %s ebitda %s debt %s cash %s" % (q["end"], n(q["ni"]), n(q["ebit"]), n(q["ebitda"]), n(q["debt"]), n(q["cash"])) for q in Q[-5:]))


if __name__ == "__main__":
    main()
