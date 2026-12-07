#!/usr/bin/env python3
"""ops 7295 - read only, re-runnable: the five engines' new code on the real documents, nothing written.

Khalid, 2026-12-07 00:32 CT: "Now add them to the corresponding engines also add a tab for each on chart.html".

From the checkout, against the real bucket:
  A  Fails to deliver desk 1.4.0, whole handler in its own dry mode: the boards with the borrow reading, the new board;
  B  short book 1.2.0: its new function on the book it published last (the handler itself grades signals: not run);
  C  AI infrastructure stack 1.1.0: its new function on the stack it published last (the handler asks a provider: not run);
  D  APAC flows 1.2.0: the block it will carry, and its bridges' companies found in the reading;
  E  catalyst calendar 2.1.0: the Taiwan dates it will add.
Nothing is written; no function is run in AWS; no key is read. The borrow table's rows are printed only for symbols a
board shows.
"""
from datetime import date, datetime, timezone
from pathlib import Path
import ast
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7295_borrow_and_taiwan_consumers_dry_run"
BUCKET = "justhodl-dashboard-live"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return ISIN.sub("<isin>", FIGI.sub("<figi>", text)).replace("\n", " ")


class ReadOnly:
    """The real bucket for reads; a write is caught and kept in memory."""

    def __init__(self, s3):
        self.s3, self.puts = s3, {}

    def get_object(self, **kw):
        return self.s3.get_object(**kw)

    def list_objects_v2(self, **kw):
        return self.s3.list_objects_v2(**kw)

    def get_paginator(self, name):
        return self.s3.get_paginator(name)

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.puts[Key] = Body


def source(engine, name="lambda_function.py"):
    return (ROOT / "aws" / "lambdas" / engine / "source" / name).read_text(encoding="utf-8")


def function(engine, name, space):
    node = [n for n in ast.parse(source(engine)).body if isinstance(n, ast.FunctionDef) and n.name == name]
    exec(compile(ast.Module(body=node, type_ignores=[]), "%s:%s" % (engine, name), "exec"), space)  # noqa: S102
    return space[name]


def main():
    import boto3
    from ops_report import report
    import borrow_read as BR
    import taiwan_read as TR
    real = boto3.client("s3", region_name="us-east-1")
    s3 = ReadOnly(real)
    bad = []
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1100])
            if not ok:
                bad.append(text)

        def doc(key):
            return json.loads(real.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7295 - the two banks in five engines, dry run from the checkout, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        book = BR.load(real, BUCKET)
        tw = TR.load(real, BUCKET)
        check(book.get("ok"), "the borrow reader reads the bank's table: day %s, %s tickers, %s days old (%s)" % (book.get("day"), book.get("tickers"), book.get("age_days"), book.get("why")))
        check(tw.get("ok"), "the Taiwan reader reads the reading: month %s, made %s (%s)" % (tw.get("month"), str(tw.get("generated_at"))[:16], tw.get("why")))

        r.section("A - Fails to deliver desk, its handler in dry mode")
        try:
            sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source"))
            import botocore.config  # noqa: F401
            spec = importlib.util.spec_from_file_location("ftd_lambda", str(ROOT / "aws" / "lambdas" / "justhodl-fails-to-deliver" / "source" / "lambda_function.py"))
            L = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(L)
            L.s3 = s3
            L.print = lambda *a, **k: None
            out = L.lambda_handler({"dry_run": True}, None)
            note, boards, counts = out.get("borrow_note") or {}, out.get("borrow_boards") or {}, out.get("borrow_rows_with_a_reading") or {}
            check(not s3.puts, "nothing was written")
            check(out.get("version") == "1.4.0" and note.get("ok"), "version %s; borrow block ok=%s (%s); as of %s, %s rows, desk %s bytes, %s s" % (
                out.get("version"), note.get("ok"), note.get("why"), out.get("as_of"), out.get("rows"), format(out.get("desk_bytes") or 0, ","), out.get("seconds")))
            r.log("borrow block: %s" % json.dumps({k: v for k, v in note.items() if k not in ("rule", "fields")}))
            check((note.get("with_a_reading") or 0) >= 0.5 * (note.get("failing_threshold_shares") or 1),
                  "%s of %s balances of 10,000 shares or more have a reading; %s cost 10%% a year or more (%s of them 50%%+, %s over 100%%); the middle one %s%%; market middle %s%%" % (
                      note.get("with_a_reading"), note.get("failing_threshold_shares"), note.get("dear"), note.get("very_dear"), note.get("over_100"), note.get("fee_median"), note.get("market_fee_median")))
            check((note.get("tickers_shown") or 0) <= BR.MOST, "the document carries a reading for %s tickers of %s in the bank: an excerpt (cap %s)" % (note.get("tickers_shown"), book.get("tickers"), BR.MOST))
            check(note.get("dear_listed") == min(note.get("dear") or 0, 400), "the dear-to-borrow board lists %s of %s" % (note.get("dear_listed"), note.get("dear")))
            r.log("rows with a reading, by board: %s" % counts)
            for name in ("dear_to_borrow", "largest_usd", "largest_stocks_usd", "threshold_like"):
                r.log("   %s (symbol, fee %%, shares on offer, capped, 5-session change, dollars, shares):" % name)
                for row in boards.get(name) or []:
                    r.log("      %s" % row)
            dear = boards.get("dear_to_borrow") or []
            check(all(x[1] is not None and x[1] >= 10 for x in dear) and [x[1] for x in dear] == sorted((x[1] for x in dear), reverse=True), "the dear board is at 10% or more, dearest first")
            was = doc("data/fails-to-deliver.json")
            check(was.get("as_of") == out.get("as_of") and was["headline"]["securities"] == out.get("securities"),
                  "against the published desk (%s): the same date and the same %s securities - the fails figures are untouched" % (was.get("version"), out.get("securities")))
        except Exception as exc:  # noqa: BLE001
            check(False, "A failed: %s: %s" % (type(exc).__name__, exc))

        r.section("B - short book: the cost of each short")
        try:
            sb = doc("data/short-book.json")
            rows = [dict(x) for x in sb.get("book") or []]
            fn = function("justhodl-short-book", "borrow_context", {"borrow_read": BR, "s3": real, "S3_BUCKET": BUCKET})
            note = fn(rows)
            check(note.get("ok"), "book of %s rows (published v%s): %s matched; dear %s; scarce %s" % (len(rows), sb.get("version"), note.get("matched"), note.get("dear"), note.get("scarce")))
            for x in rows:
                r.log("   %-6s score %-4s borrow %s" % (x.get("ticker"), x.get("score"), json.dumps(x.get("borrow"))))
            check([(x["ticker"], x["score"]) for x in rows] == [(x["ticker"], x["score"]) for x in sb.get("book") or []], "the book's rows and scores are as published")
        except Exception as exc:  # noqa: BLE001
            check(False, "B failed: %s: %s" % (type(exc).__name__, exc))

        r.section("C - AI infrastructure stack: Taiwan's monthly sales beside the layers")
        try:
            st = doc("data/ai-infra-stack.json")
            stack = [dict(x) for x in st.get("stack") or []]
            names = [dict(n) for layer in stack for n in layer.get("names") or []]
            text = source("justhodl-ai-infra-stack")
            roles = ast.literal_eval(re.search(r"^TAIWAN_ROLES = (\{.*?^\})", text, re.M | re.S).group(1))
            fn = function("justhodl-ai-infra-stack", "taiwan_layer", {"taiwan_read": TR, "TAIWAN_ROLES": roles, "s3": real, "S3_BUCKET": BUCKET})
            block = fn(stack, names)
            check(block.get("ok") and set(block.get("layers_with_a_reading") or []) == set(roles) & {x["layer"] for x in stack},
                  "stack of %s layers (published v%s): a reading on %s" % (len(stack), st.get("version"), block.get("layers_with_a_reading")))
            r.log("headline: %s" % block.get("headline"))
            for layer in stack:
                t = layer.get("taiwan_sales")
                if t:
                    r.log("   %-20s %s: NT$%sbn, %+.1f%% on the year, %s companies; largest %s" % (
                        layer["layer"], "+".join(t["roles"]), t["revenue_twd_bn"], t["yoy"], t["companies"], [(c["name"], c["yoy"]) for c in t["largest"]]))
            own = [(n["symbol"], n["taiwan_monthly_sales"]) for n in names if n.get("taiwan_monthly_sales")]
            check(len(own) >= 1, "Taiwan filers among the stack's names carry their own month: %s" % own)
            r.log("being filed: %s" % json.dumps({k: v for k, v in (block.get("being_filed") or {}).items() if k != "chain"}))
        except Exception as exc:  # noqa: BLE001
            check(False, "C failed: %s: %s" % (type(exc).__name__, exc))

        r.section("D - APAC flows: the company-sales block and its bridges")
        try:
            brief = TR.brief(tw)
            text = source("justhodl-apac-flows")
            bridges = ast.literal_eval(re.search(r"^BRIDGES = (\[.*?^\])", text, re.M | re.S).group(1))
            check(brief.get("ok") and len(brief.get("groups") or []) == 12, "the block: month %s, chain %s, %s groups, %s largest, US-listed %s, %s bytes" % (
                brief.get("month"), json.dumps(brief.get("chain")), len(brief.get("groups") or []), len(brief.get("largest") or []), sorted(brief.get("us_listed") or {}), len(json.dumps(brief))))
            for g in brief.get("groups") or []:
                r.log("   %-28s %2s companies  NT$%8sbn  %+7.1f%% on the year  three months %+7.1f%%  %s" % (g["role"], g["companies"], g["revenue_twd_bn"], g["yoy"], g["yoy_3m"] or 0, g["trend"]))
            for b in bridges:
                found = [TR.company(tw, c) for c in b["tw_codes"]]
                check(all(found), "bridge '%s': %s" % (b["name"], [(c["name"], c["month"], c["yoy"]) for c in found if c]))
            af = doc("data/apac-flows.json")
            r.log("published apac-flows v%s; its export-orders block today: %s" % (af.get("version"), json.dumps(af.get("taiwan_fundamentals"))[:200]))
        except Exception as exc:  # noqa: BLE001
            check(False, "D failed: %s: %s" % (type(exc).__name__, exc))

        r.section("E - catalyst calendar: the Taiwan dates")
        try:
            sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-catalyst-calendar" / "source"))
            import catalyst_sources as CS
            events = CS.taiwan_sales_events(tw.get("doc"), date.today(), 60)
            check(1 <= len(events) <= 4 and all(e["type"] == "TAIWAN_SALES" for e in events), "%s events" % len(events))
            for e in events:
                r.log("   %s  %s  -  %s" % (e["date"], e["title"], e["subtitle"]))
            cal = doc("data/catalyst-calendar.json")
            r.log("published calendar v%s: %s events, %s ahead; types %s" % (cal.get("version"), cal.get("n_events"), cal.get("n_ahead"), sorted(cal.get("by_type") or {})))
        except Exception as exc:  # noqa: BLE001
            check(False, "E failed: %s: %s" % (type(exc).__name__, exc))

        r.section("verdict")
        check(not s3.puts, "nothing was written by any part")
        r.kv(failed=len(bad))
        if bad:
            raise SystemExit(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
