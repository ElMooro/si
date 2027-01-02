#!/usr/bin/env python3
"""ops 7304 - read only, re-runnable: the four research engines' new code on the real documents, nothing written.

Khalid, 2026-12-07 02:14 CT: "First work on this: Not done - Four engines left alone: Asia leads, boom stage, squeeze
pre-trigger and microcap float squeeze ... - Broken feed found: the Taiwan export-orders engine returns errors on both
its feeds".

From the checkout, against the real bucket:
  A  microcap float squeeze 1.2.0: its borrow step on the tickers it published last (one read of the closed table
     through the shared reader; only those tickers' readings are printed);
  B  squeeze pre-trigger 2.1.0: its borrow context from the PUBLISHED borrow page's document;
  C  Asia leads 1.5.0: the Taiwan company-sales context it will carry;
  D  boom stage 1.8.0: the Taiwan chip companies' sales figure and whether the TW-semis pair will stand on it;
  E  Taiwan export orders 1.1.0: the handler in its own dry mode (four requests to public government hosts), and the
     block APAC flows 1.2.1 will carry from it.
Nothing is written; no function is run in AWS; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import ast
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7304_research_engines_take_the_banks_dry_run"
BUCKET = "justhodl-dashboard-live"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")
FLAGS = ("calls_eligible", "sizing_eligible", "execution_eligible")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return ISIN.sub("<isin>", FIGI.sub("<figi>", text)).replace("\n", " ")


class ReadOnly:
    """The real bucket for reads; a write is caught and kept in memory."""

    def __init__(self, s3):
        self.s3, self.puts, self.gets = s3, {}, []

    def get_object(self, **kw):
        self.gets.append(kw.get("Key"))
        return self.s3.get_object(**kw)

    def put_object(self, Bucket, Key, Body, **kw):  # noqa: N803
        self.puts[Key] = Body


def lines(engine, name):
    return (ROOT / "aws" / "lambdas" / engine / "source" / name).read_text(encoding="utf-8")


def take(engine, name, wanted, space):
    """Run only the named top-level functions and constants of one source file in `space` (no module import)."""
    nodes = []
    for n in ast.parse(lines(engine, name)).body:
        if isinstance(n, ast.FunctionDef) and n.name in wanted:
            nodes.append(n)
        elif isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in wanted for t in n.targets):
            nodes.append(n)
    found = {getattr(n, "name", None) or n.targets[0].id for n in nodes}
    assert found == set(wanted), "not found in %s/%s: %s" % (engine, name, sorted(set(wanted) - found))
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "%s:%s" % (engine, name), "exec"), space)  # noqa: S102
    return space


def module(engine, name):
    path = ROOT / "aws" / "lambdas" / engine / "source" / name
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location("dry_%s_%s" % (engine.replace("-", "_"), path.stem), path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from ops_report import report
    import borrow_read as BR
    import taiwan_read as TR
    real = boto3.client("s3", region_name="us-east-1")
    bad = []
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                bad.append(text)

        def raw(key):
            return real.get_object(Bucket=BUCKET, Key=key)["Body"].read()

        r.heading("ops 7304 - the banks in the four research engines, dry run from the checkout, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        # ---------------------------------------------------------------- A
        r.section("A - microcap float squeeze 1.2.0: the borrow step on the tickers it published last")
        try:
            published = json.loads(raw("data/microcap-float-squeeze.json"))
            records = [{"ticker": row.get("ticker")} for row in published.get("request_records") or [] if isinstance(row, dict) and isinstance(row.get("ticker"), str)]
            r.log("the document it published last: version %s, generated %s, %d request records, %d distinct tickers" % (
                published.get("version"), str(published.get("generated_at"))[:16], len(records), len({x["ticker"] for x in records})))
            observations = module("justhodl-microcap-float-squeeze", "float_observations.py")
            s3 = ReadOnly(real)
            space = take("justhodl-microcap-float-squeeze", "lambda_function.py", {"_float_borrow"},
                         {"S3": s3, "BUCKET": BUCKET, "borrow_read": BR, "number": observations.number})
            ctx = space["_float_borrow"](records, now.date())
            check(ctx["status"] == "read", "status %s (%s): %d tickers asked, %d with a reading, %d at 10%% a year or more, %d at 50%% or more, %d with few shares on offer" % (
                ctx["status"], ctx["reason"], ctx["requested_tickers"], ctx["tickers_with_reading"], ctx["tickers_dear"], ctx["tickers_very_dear"], ctx["tickers_scarce"]))
            check(s3.gets == [BR.LATEST] and not s3.puts, "one read, through the reader, of the bank's newest table; nothing written (%d reads, %d writes)" % (len(s3.gets), len(s3.puts)))
            src = ctx.get("source") or {}
            r.log("what the document will say of its source: day %s, file time %s, %s tickers in the bank, %s shown; rule: %s" % (
                src.get("day"), src.get("file_time_new_york"), src.get("tickers_in_the_bank"), src.get("tickers_shown"), src.get("rule")))
            check(all(ctx[f] is False for f in FLAGS + ("independent_evidence_eligible", "borrow_rate_established", "original_retained_under_public_sources")),
                  "every eligibility flag is False; no borrow rate is established; the table is not kept under the public sources")
            got = [x for x in records if (x.get("borrow_context") or {}).get("status") == "reading"]
            fees = sorted((x["borrow_context"]["fee"] for x in got if isinstance(x["borrow_context"].get("fee"), (int, float))))
            if fees:
                r.log("fee across the engine's own rows: lowest %.2f%%, middle %.2f%%, highest %s%% a year; the market's middle is %s%%" % (
                    fees[0], fees[len(fees) // 2], format(fees[-1], ",.2f"), src.get("market_fee_median")))
            seen, top = set(), []
            for x in sorted(got, key=lambda x: -(x["borrow_context"].get("fee") or 0)):
                if x["ticker"] not in seen:
                    seen.add(x["ticker"])
                    top.append("%s %s%% (%s shares%s)" % (x["ticker"], format(x["borrow_context"]["fee"], ",.2f"), format(int(x["borrow_context"].get("available") or 0), ","),
                                                           " or more" if x["borrow_context"].get("capped") else ""))
                if len(top) == 12:
                    break
            r.log("dearest twelve of its own rows: " + "; ".join(top))
            body = json.dumps({"borrow_context": ctx, "rows": [x.get("borrow_context") for x in records]}, separators=(",", ":"), allow_nan=False).encode()
            back = observations.strict(body)
            check(back["borrow_context"]["status"] == ctx["status"], "the context passes the engine's own strict reader; it adds %s bytes to a document of %s bytes" % (
                format(len(body), ","), format(len(json.dumps(published, separators=(",", ":"))), ",")))
            check(len({x["ticker"] for x in records}) <= BR.MOST, "its rows are an excerpt (%d tickers; the reader refuses more than %d)" % (len({x["ticker"] for x in records}), BR.MOST))
        except Exception as e:  # noqa: BLE001
            check(False, "A failed: %s: %s" % (type(e).__name__, e))

        # ---------------------------------------------------------------- B
        r.section("B - squeeze pre-trigger 2.1.0: the borrow context from the published borrow page's document")
        try:
            sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-squeeze-pretrigger" / "source"))
            model = module("justhodl-squeeze-pretrigger", "squeeze_research_model.py")
            check(model.INPUTS.get("borrow") == "data/borrow-desk.json" and "borrow-bank" not in lines("justhodl-squeeze-pretrigger", "squeeze_research_model.py"),
                  "the fourth declared input is the PUBLISHED document %s; the closed table is not named" % model.INPUTS.get("borrow"))
            body = raw(model.INPUTS["borrow"])
            desk = json.loads(body)
            ctx = model.borrow_context(desk)
            boards = ctx.get("boards") or {}
            check(ctx["status"] == "descriptive_excerpt", "status %s: day %s, %d boards, columns %s; the input is %s bytes and is kept whole beside each run" % (
                ctx["status"], ctx.get("day"), len(boards), ctx.get("columns"), format(len(body), ",")))
            for key, board in list(boards.items())[:12]:
                r.log("   board %-28s %4d rows in the source, %3d carried; first: %s" % (key, board["rows_in_source"], len(board["rows"]), board["rows"][0][:3] if board["rows"] else None))
            check(all(len(b["rows"]) <= model.BORROW_ROWS for b in boards.values()), "no board carries more than %d rows" % model.BORROW_ROWS)
            check(all(ctx.get(f) is False for f in model.FLAGS) and ctx.get("independent_investment_votes") == 0, "its flags are False and it casts no vote")
            market = ctx.get("market") or {}
            r.log("the market's counts as published: " + clean(json.dumps({k: market[k] for k in list(market)[:10]}))[:500])
            r.log("the context is %s bytes" % format(len(json.dumps(ctx, separators=(",", ":"))), ","))
        except Exception as e:  # noqa: BLE001
            check(False, "B failed: %s: %s" % (type(e).__name__, e))

        # ---------------------------------------------------------------- C
        r.section("C - Asia leads 1.5.0: the Taiwan company-sales context")
        try:
            measurements = module("justhodl-asia-leads", "asia_measurements.py")
            space = take("justhodl-asia-leads", "asia_store.py", {"company_sales", "CONTEXT"}, {"taiwan_read": TR, "measurements": measurements})
            key = space["CONTEXT"][0]
            out = space["company_sales"]({key: {"raw": raw(key)}}, now.isoformat())
            check(out.get("ok") is True, "ok %s (%s): month %s; %s" % (out.get("ok"), out.get("why"), out.get("month"), out.get("headline")))
            check(out.get("research_status") == "descriptive_company_filings_context" and all(out.get(f) is False for f in measurements.FLAGS),
                  "a description beside the export series: research status %s, every flag False" % out.get("research_status"))
            r.log("fields: %s; %s bytes" % (sorted(out)[:24], format(len(json.dumps(out, separators=(",", ":"), ensure_ascii=False).encode()), ",")))
            missing = space["company_sales"]({}, now.isoformat())
            check(missing.get("ok") is False and all(missing.get(f) is False for f in measurements.FLAGS), "without the reading it says so and goes on: %s" % missing.get("why"))
        except Exception as e:  # noqa: BLE001
            check(False, "C failed: %s: %s" % (type(e).__name__, e))

        # ---------------------------------------------------------------- D
        r.section("D - boom stage 1.8.0: the Taiwan chip companies' sales and the TW-semis pair")
        try:
            space = take("justhodl-boom-stage", "lambda_function.py", {"_taiwan_sales", "TAIWAN_SEMIS"},
                         {"taiwan_read": TR, "_get": lambda key: json.loads(raw(key))})
            sales = space["_taiwan_sales"](now)
            context = sales.get("context") or {}
            check(isinstance(sales.get("semis_yoy"), (int, float)), "chip companies' sales on the year: %s%% in %s (%s companies, NT$%s bn; the whole hardware chain %s%%, %s)%s" % (
                sales.get("semis_yoy"), sales.get("month"), context.get("chip_companies"), context.get("chip_revenue_twd_bn"), context.get("hardware_chain_yoy_pct"),
                context.get("hardware_chain_trend"), "" if not sales.get("why") else " - " + str(sales.get("why"))))
            r.log("by group: " + clean(json.dumps(context.get("by_group"), ensure_ascii=False))[:700])
            asia = json.loads(raw("data/asia-leads.json"))
            orders, exports = asia.get("taiwan_orders") or {}, asia.get("taiwan_exports") or {}
            stands = orders.get("yoy_pct") is None and orders.get("yoy") is None
            r.log("Asia leads today: orders on the year %s / %s, goods exports on the year %s -> the pair will stand on %s" % (
                orders.get("yoy_pct"), orders.get("yoy"), exports.get("yoy_pct"),
                "the chip companies' filed sales (%s%%)" % sales.get("semis_yoy") if stands else "the export orders, as before"))
            published = json.loads(raw("data/boom-stage.json"))
            pair = [p for p in published.get("pairs") or [] if isinstance(p, dict) and p.get("id") == "TW-semis"]
            for p in pair[:1]:
                value = p.get("value") or {}
                r.log("the pair as published last (version %s): %s | value source: %s | on the year %s | stage %s" % (
                    published.get("version"), p.get("id"), clean(value.get("src"))[:140], value.get("yoy_pct"), p.get("stage")))
            if not pair:
                r.log("the published document (version %s) lists no TW-semis pair under 'pairs'; its top fields: %s" % (published.get("version"), sorted(published)[:14]))
        except Exception as e:  # noqa: BLE001
            check(False, "D failed: %s: %s" % (type(e).__name__, e))

        # ---------------------------------------------------------------- E
        r.section("E - Taiwan export orders 1.1.0 in its dry mode, and the block APAC flows 1.2.1 will carry")
        try:
            moea = module("justhodl-taiwan-moea", "lambda_function.py")
            guard = ReadOnly(real)
            for name in ("s3", "S3"):
                if hasattr(moea, name):
                    setattr(moea, name, guard)
            res = moea.lambda_handler({"dry_run": True}, None)
            doc = res.get("document") if isinstance(res, dict) and isinstance(res.get("document"), dict) else res
            eo = (doc.get("export_orders") or {}) if isinstance(doc, dict) else {}
            sc = ((doc.get("semiconductor") or {}).get("production") or {}) if isinstance(doc, dict) else {}
            check(not guard.puts, "the dry mode writes nothing (%d writes caught)" % len(guard.puts))
            check(eo.get("latest_period") is not None, "export orders: %s, on the year %s%% (three-month %s%%), read %s; door: %s; %s months behind, stale %s" % (
                eo.get("latest_period"), eo.get("yoy_pct"), eo.get("yoy_3mma_pct"), eo.get("read"), eo.get("door"), eo.get("months_behind"), eo.get("stale")))
            check(sc.get("latest_period") is not None, "electronic-components production: %s, on the year %s%% (three-month %s%%); door: %s; %s months behind, stale %s" % (
                sc.get("latest_period"), sc.get("yoy_pct"), sc.get("yoy_3mma_pct"), sc.get("door"), sc.get("months_behind"), sc.get("stale")))
            r.log("the document: version %s, stale %s, doors %s; headline: %s" % (doc.get("version"), doc.get("stale"), clean(json.dumps(doc.get("doors"), ensure_ascii=False))[:300],
                                                                                 clean(doc.get("headline"))[:300]))
            block = {"as_of": eo.get("latest_period"), "months_behind": eo.get("months_behind"), "stale": bool(doc.get("stale") or eo.get("stale") or sc.get("stale")), "door": eo.get("door")}
            apac = lines("justhodl-apac-flows", "lambda_function.py")
            check('"months_behind": eo.get("months_behind"), "stale": bool(tm.get("stale") or eo.get("stale") or sc.get("stale")),' in apac and '"version": "1.2.1"' in apac,
                  "APAC flows 1.2.1 will carry its age beside the figures: %s" % block)
            hard = 95
            r.log("the canary grid leaves a reading older than %d days out of its composite: this copy's month is %s, so its two Taiwan canaries stay out until a fresher file answers" % (hard, eo.get("latest_period")))
        except Exception as e:  # noqa: BLE001
            check(False, "E failed: %s: %s" % (type(e).__name__, e))

        r.section("Verdict")
        if bad:
            r.fail("%d checks failed" % len(bad))
        else:
            r.ok("dry run clean: nothing written, no function run in AWS")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
