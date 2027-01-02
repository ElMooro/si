#!/usr/bin/env python3
"""ops 7314 - read only, re-runnable: the China repair's new code run on today's real documents, before any deploy.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair).

Three engines take the bank's reading (data/china-money.json) through the shared reader. This runs each engine's new
function from the repository on the documents as they stand and shows what its next run would publish:

  1. justhodl-china-liquidity 2.1.0 - the store's projection with the reading as declared context: the new block,
     and proof that nothing else in the document moves (verdict WAIT, reviewed money fields, every flag)
  2. justhodl-boom-stage 1.9.0 - the CN-broad pair's value leg and the stage it gives with today's port volume
  3. justhodl-global-tide 1.2 - the China leg, beside the leg it publishes today

Nothing is written; no function is run in AWS; no key is read; no provider is asked.
"""
from datetime import datetime, timezone
from pathlib import Path
import ast
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7314_china_repair_dry_run"
BUCKET = "justhodl-dashboard-live"
LAMBDAS = ROOT / "aws" / "lambdas"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=520):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


def functions(engine, names, space):
    """Named functions of an engine's entry file, compiled alone into `space` (the module itself is not imported)."""
    text = (LAMBDAS / engine / "source" / "lambda_function.py").read_text(encoding="utf-8")
    tree = ast.parse(text)
    for name in names:
        node = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name]
        assert len(node) == 1, (engine, name)
        exec(compile(ast.Module(body=node, type_ignores=[]), "%s:%s" % (engine, name), "exec"), space)
    return space


def main():
    import boto3
    from ops_report import report
    import china_money_read as reader
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def raw(key):
            body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        r.heading("ops 7314 - the China repair on today's documents, before deploy (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        money_raw = raw("data/china-money.json")
        book = reader.parse(money_raw, today=now.date())
        if not check(book.get("ok"), "the bank's reading: month %s, %s months behind, stale %s%s" % (book.get("month"), book.get("months_behind"), book.get("stale"), "" if book.get("ok") else " - " + str(book.get("why")))):
            raise SystemExit(1)
        brief = reader.brief(book)

        r.section("1. justhodl-china-liquidity 2.1.0: the document with the reading as declared context")
        sys.path.insert(0, str(LAMBDAS / "justhodl-china-liquidity" / "source"))
        import china_store as store
        live = json.loads(raw(store.HEAD))
        at = now.isoformat()
        block = store.official_money({store.CONTEXT[0]: {"raw": money_raw, "etag": "dry"}}, at)
        check(block.get("ok") and block.get("month") == book["month"] and block.get("research_status") == "descriptive_official_statistics_context",
              "official_money: month %s; M2 %s%%, M1 %s%%, M0 %s%%; financing %s%% (%s); impulse %s pts; %d bytes" % (
                  block.get("month"), block["money"]["m2"]["yoy_pct"], block["money"]["m1"]["yoy_pct"], block["money"]["m0"]["yoy_pct"],
                  block["financing"]["stock_yoy_pct"], block["financing"]["trend"], block["credit_impulse"]["pp"], len(json.dumps(block, ensure_ascii=False))))
        check(all(block.get(flag) is False for flag in store.measurements.FLAGS), "every flag of the block is False: %s" % small({f: block.get(f) for f in store.measurements.FLAGS}))
        r.log("headline carried: %s" % clean(block.get("headline")))
        # the projection as the engine builds it, on the live document's own older calculation and review
        made = store.projection(live, live.get("legacy_calculation") or {}, live.get("measurement_review") or {}, at, store.compiler_hashes(), {store.CONTEXT[0]: {"raw": money_raw, "etag": "dry"}})
        moved = sorted(k for k in set(made) | set(live) if made.get(k) != live.get(k))
        expected = {"official_money", "version", "generated_at", "compiler_sha256", "publication_context"}
        check(set(moved) <= expected and "official_money" in moved, "top-level names that differ from today's document: %s" % moved)
        check((made["regime"], made["portfolio_action"], made["version"]) == ("WAIT", "WAIT", "2.1.0") and made["calls_eligible"] is False,
              "verdict untouched: regime %s, portfolio_action %s, calls_eligible %s; version %s" % (made["regime"], made["portfolio_action"], made["calls_eligible"], made["version"]))
        check(made["money"] == live["money"] and made["credit_impulse"] == live["credit_impulse"] and made["tsf"] == live["tsf"],
              "the engine's own money, credit_impulse and tsf blocks are exactly today's (m1 %s, m2 %s, impulse %s)" % (
                  made["money"].get("m1_yoy_pct"), made["money"].get("m2_yoy_pct"), made["credit_impulse"].get("value_pp")))
        check(made["compiler_sha256"].get("china_money_read.py") and len(made["compiler_sha256"]) == len(store.COMPILERS), "the reader is named among the compilers (%d files)" % len(made["compiler_sha256"]))
        size = len(store.encode(made))
        r.log("document size %s bytes (today %s)" % (format(size, ","), format(len(store.encode(live)), ",")))
        missing = store.official_money({store.CONTEXT[0]: None}, at)
        check(missing.get("ok") is False and missing.get("why"), "without the reading the block says why and the engine still publishes: %s" % small(missing.get("why")))

        r.section("2. justhodl-boom-stage 1.9.0: the CN-broad pair")
        boom = json.loads(raw("data/boom-stage.json"))
        pair = next((p for p in boom.get("pairs") or [] if p.get("id") == "CN-broad"), {})
        space = functions("justhodl-boom-stage", ("_china_financing", "_stage"), {"china_money_read": reader, "_get": lambda key: json.loads(money_raw) if key == reader.DOCUMENT else {}})
        fin = space["_china_financing"](now)
        vol = (pair.get("volume") or {}).get("vs_baseline_pct")
        stage, why = space["_stage"](fin.get("flow_12m_yoy"), vol)
        r.log("today (version %s): stage %s (%s); value %s" % (boom.get("version"), pair.get("stage"), pair.get("why"), small(pair.get("value"))))
        check(isinstance(fin.get("flow_12m_yoy"), (int, float)) and fin.get("month") == book["month"],
              "the value leg from the bank: new financing over 12 months %s%% on the 12 before (%s, ¥%s trn); context %s" % (fin.get("flow_12m_yoy"), fin.get("month"), fin.get("flow_12m_trn"), small(fin.get("context"), 600)))
        check(stage != "NA", "with gateway-port volume %s%% against its baseline the pair would read %s (%s)" % (vol, stage, why))
        liquidity_flow = ((live.get("tsf") or {}).get("pboc_cn") or {})
        r.log("the liquidity engine's own reading of the release: flow %s, change on the year %s (a figure there would still take the leg)" % (liquidity_flow.get("flow_trn_cny"), liquidity_flow.get("yoy_delta_trn")))

        r.section("3. justhodl-global-tide 1.2: the China leg")
        tide = json.loads(raw("data/global-tide.json"))
        space = functions("justhodl-global-tide", ("_dig", "_plain", "_china_leg"), {"china_money_read": reader})
        leg = space["_china_leg"](live, book)
        r.log("today (version %s): %s" % (tide.get("version"), small(tide.get("china"))))
        check((leg["m2_yoy_pct"], leg["m1_yoy_pct"]) == (reader.growth(book, "m2"), reader.growth(book, "m1")) and leg["usdcny"] == (live.get("currency") or {}).get("usd_cny"),
              "next run: %s" % small(leg, 900))
        check(leg["injection_score"] is None, "no injection score is made up: the tide's score keeps %s" % small((tide.get("gli") or {}).get("components")))
        bare = space["_china_leg"](live, None)
        check((bare["m2_yoy_pct"], bare["m1_yoy_pct"]) == (None, None) and bare["usdcny"] == leg["usdcny"], "without the reading it shows no money growth rather than the older calculation's: %s" % small({k: bare[k] for k in ("m2_yoy_pct", "m1_yoy_pct", "usdcny", "money_why")}))

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
