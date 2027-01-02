#!/usr/bin/env python3
"""ops 7291 - read only, re-runnable: justhodl-borrow-desk run from the checkout on the real borrow bank.

Khalid, 2026-12-06 23:22 CT: "Give me direct links to view these different data".

The engine reads the bank's newest table and the warehouse's list of listings from the real bucket; what it would
publish (data/borrow-desk.json) is built in memory and described here: the market's counts, the fee bands, the four
boards with their first rows. Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-borrow-desk" / "source"
sys.path.insert(0, str(SRC))
NAME = "ops_7291_borrow_desk_dry_run"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return ISIN.sub("<isin>", FIGI.sub("<figi>", text)).replace("\n", " ")


class ReadOnly:
    """The real bucket for reads; a write is caught and kept in memory."""

    def __init__(self, s3):
        self.s3, self.puts = s3, {}

    def get_object(self, **kw):
        return self.s3.get_object(**kw)

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.puts[Key] = Body


def main():
    import boto3
    from ops_report import report
    spec = importlib.util.spec_from_file_location("borrow_desk_lambda", str(SRC / "lambda_function.py"))
    L = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(L)
    bad = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                bad.append(text)

        r.heading("ops 7291 - the borrow desk, dry run from the checkout, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        s3 = ReadOnly(boto3.client("s3", region_name="us-east-1"))
        out = L.run(s3, dry=True, log=lambda *_: None)
        doc = out.pop("_document")
        r.log("the run: %s" % json.dumps(out))
        check(not s3.puts, "nothing was written")
        text = json.dumps(doc)
        check(not ISIN.search(text) and not FIGI.search(text) and "\x40" not in text, "no identifier of a security and no address in the document (%s bytes)" % format(len(text), ","))
        m = doc["market"]
        check(m["tickers"] >= 15000 and m["named"] >= 0.5 * m["tickers"], "%s tickers; %s carry a name from the list of listings (the broker's file also lists names that list does not: over-the-counter lines)" % (format(m["tickers"], ","), format(m["named"], ",")))
        check(sum(b["tickers"] for b in doc["bands"]) == m["with_fee"], "every ticker with a fee is in one band: %s" % [(b["label"], b["tickers"]) for b in doc["bands"]])
        check(doc["shown"]["tickers"] <= 800 and doc["shown"]["tickers"] < 0.06 * doc["shown"]["of"], "the boards show %d of %d tickers: an excerpt" % (doc["shown"]["tickers"], doc["shown"]["of"]))
        r.log("day %s, file read %s New York, sessions held %s, change basis %s, history %s" % (doc["day"], doc["file_time_new_york"], doc["sessions_held"], doc["change_basis_sessions"], doc["history"]))
        for b in doc["boards"]:
            r.log("   %-24s %3d rows; first three: %s" % (b["title"], len(b["rows"]), [[x[0], (x[1] or "")[:26], x[2], x[3], x[5]] for x in b["rows"][:3]]))
        kinds = {}
        for b in doc["boards"]:
            for x in b["rows"]:
                kinds[x[2]] = kinds.get(x[2], 0) + 1
        r.log("kinds on the boards: %s" % dict(sorted(kinds.items(), key=lambda kv: -kv[1])))
        r.kv(failed=len(bad), bytes=len(text))
        if bad:
            raise SystemExit(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
