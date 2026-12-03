#!/usr/bin/env python3
"""ops 7231 - read only, re-runnable: the Share Flows desk engine on the real warehouse (dry run, nothing written).

Loads justhodl-share-flows-desk from the repository, gives it the real bucket for reads and refuses every write, runs
one whole pass over the SEC company facts the warehouse keeps, and prints what it would publish: how long, how many
companies, the reads and flags, each board's leaders and a set of names anyone can check against a 10-K.

No key is read; no filer number is printed.
"""
from pathlib import Path
import importlib.util
import json
import re
import statistics
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SRC = ROOT / "aws" / "lambdas" / "justhodl-share-flows-desk" / "source"
NAME = "ops_7231_share_flows_desk_dry_run"
MASK = re.compile(r"[\w.+-]+\x40[\w.-]+|(?:api_?key|token|auth)=[^&\s\"']+|Bearer\s+\S+|\b[A-Za-z0-9_\-]{28,}\b")
KNOWN = ("AAPL", "MSFT", "GOOGL", "META", "NVDA", "AMZN", "TSLA", "XOM", "JPM", "BRK.B", "WMT", "ORCL", "AVGO", "HD", "CVX", "PLTR", "SNOW", "GME", "AMC", "MSTR", "COIN", "CVNA", "RIVN", "FITB")


def clean(text):
    return MASK.sub("[masked]", str(text))


def usd(v):
    if v is None:
        return "-"
    a = abs(v)
    return ("-" if v < 0 else "") + ("$%.1fbn" % (a / 1e9) if a >= 1e9 else "$%.1fM" % (a / 1e6) if a >= 1e6 else "$%.0fK" % (a / 1e3))


def pc(v, d=1):
    return "-" if v is None else ("%+." + str(d) + "f%%") % v


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    real = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))
    fails = []

    class ReadOnly:
        gets = 0

        def get_object(self, **kw):
            ReadOnly.gets += 1
            return real.get_object(**kw)

        def list_objects_v2(self, **kw):
            return real.list_objects_v2(**kw)

        def put_object(self, **kw):
            raise AssertionError("a dry run writes nothing: %s" % kw.get("Key"))

    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:900])
            if not ok:
                fails.append(text)

        r.heading("ops 7231 - the Share Flows desk engine on the real warehouse (dry run, nothing written)")
        sys.path.insert(0, str(SRC))
        spec = importlib.util.spec_from_file_location("sf_engine", str(SRC / "lambda_function.py"))
        L = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(L)
        L.s3 = ReadOnly()
        L.print = lambda *a, **k: None
        L.BUDGET_S = 1500                                # the runner is not the function: the pass is timed, not cut
        kept, encode = {}, L._encode

        def keep(value):
            if isinstance(value, dict):
                kept["desk" if value.get("boards") else "table"] = value
            return encode(value)
        L._encode = keep

        r.section("A. the run")
        t0 = time.time()
        out = L.lambda_handler({"dry_run": True}, None)
        took = time.time() - t0
        desk, table = kept["desk"], kept["table"]
        cols = table["cols"]
        rows = [dict(zip(cols, x)) for x in table["rows"]]
        by = {x["ticker"]: x for x in rows}
        h = desk["headline"]
        r.log("ran %.0f s; %s objects read; wrote nothing; version %s; price day %s" % (took, format(ReadOnly.gets, ","), out["version"], out["price_day"]))
        r.log("filers: %s" % out["filers"])
        r.log("documents: desk %s B, table %s B (%s rows); missing: %s" % (format(out["desk_bytes"], ","), format(out["table_bytes"], ","), format(len(rows), ","), out["missing"] or "nothing"))
        check(not out["filers"]["left"] and out["filers"]["unreadable"] <= 0.02 * out["filers"]["filers"], "the pass was whole (%d left, %d unreadable of %d)" % (out["filers"]["left"], out["filers"]["unreadable"], out["filers"]["filers"]))
        check(took < 600, "one pass takes %.0f s here; the function has 900 s" % took)
        check(out["table_bytes"] < 4_000_000 and out["desk_bytes"] < 1_500_000, "the documents are light enough for a page")
        check(len(rows) >= 2800, "%s rows" % format(len(rows), ","))

        r.section("B. the population")
        r.log("companies %s (old %s); with a share count %s; with a market value %s; with insider trades %s" % (
            format(h["companies"], ","), h["old"], format(h["with_share_count"], ","), format(h["with_market_value"], ","), h["with_insider_trades"]))
        r.log("reads: %s" % "; ".join("%s %s" % (k, v) for k, v in h["reads"].items()))
        r.log("flags: %s" % "; ".join("%s %s" % (k, v) for k, v in h["flags"].items()))
        r.log("twelve months, all companies: buybacks %s; stock sold %s; stock pay %s; dividends %s; median share count change %s" % (
            usd(h["buybacks_ttm_usd"]), usd(h["issuance_ttm_usd"]), usd(h["sbc_ttm_usd"]), usd(h["div_ttm_usd"]), pc(h["median_sh_yoy_pct"], 2)))
        fresh = [x for x in rows if not x["old"]]
        for k, label in (("buyback_ttm_usd", "a buyback"), ("issuance_ttm_usd", "stock sold"), ("sbc_ttm_usd", "stock pay"), ("div_ttm_usd", "dividends"), ("sh_yoy_pct", "a share count"),
                         ("sh_3y_cagr_pct", "a three-year change"), ("sh_qoq_pct", "a quarter change"), ("late", "a line older than the company's twelve months")):
            r.log("   %-46s %5d of %d" % ("reports " + label, sum(1 for x in fresh if x[k] not in (None, [])), len(fresh)))
        suspect = [x for x in fresh if x["data_suspect"]]
        r.log("share count from two filings (marked, off the ranked boards): %d: %s" % (len(suspect), "; ".join("%s %s" % (x["ticker"], pc(x["sh_yoy_pct"])) for x in suspect[:12])))
        through = sorted(x["through"] for x in fresh)
        r.log("twelve months ending: oldest %s, median %s, newest %s" % (through[0], through[len(through) // 2], through[-1]))
        neg = [x for x in fresh if (x["buyback_ttm_usd"] or 0) < 0 or (x["issuance_ttm_usd"] or 0) < 0 or (x["sbc_ttm_usd"] or 0) < 0]
        r.log("a negative cash line (a reversal as reported): %d: %s" % (len(neg), "; ".join("%s bb %s iss %s sbc %s" % (x["ticker"], usd(x["buyback_ttm_usd"]), usd(x["issuance_ttm_usd"]), usd(x["sbc_ttm_usd"])) for x in neg[:10])))
        big = sorted((x for x in fresh if x["buyback_yield_pct"] is not None), key=lambda x: -x["buyback_yield_pct"])[:12]
        r.log("the largest buyback yields of all, any size: %s" % "; ".join("%s %s of %s" % (x["ticker"], pc(x["buyback_yield_pct"]), usd(x["market_cap"])) for x in big))

        r.section("C. names anyone can check against a 10-K")
        for t in KNOWN:
            x = by.get(t)
            if not x:
                r.log("   %-6s not in the table" % t)
                continue
            r.log(clean("   %-6s %-22s %-16s count %s (diluted %s, qoq %s, 3y %s/yr, %s) | buyback %s (%s) | sold %s | pay %s (%s) | div %s | net %s | total %s | cap %s (%s sh) | insiders +%s -%s | to %s%s%s %s" % (
                t, (x["name"] or "")[:22], x["read"], pc(x["sh_yoy_pct"], 2), pc(x["sh_dil_yoy_pct"], 2), pc(x["sh_qoq_pct"], 2), pc(x["sh_3y_cagr_pct"], 2), x["sh_basis"],
                usd(x["buyback_ttm_usd"]), pc(x["buyback_yield_pct"], 2), usd(x["issuance_ttm_usd"]), usd(x["sbc_ttm_usd"]), pc(x["sbc_pct_mcap"], 2), usd(x["div_ttm_usd"]),
                pc(x["buyback_net_yield_pct"], 2), pc(x["total_shareholder_yield_pct"], 2), usd(x["market_cap"]), format(x["shares_outstanding"] or 0, ","), usd(x["insider_buy_usd"]), usd(x["insider_sell_usd"]),
                x["through"], " OLD" if x["old"] else "", " late:%s" % x["late"] if x["late"] else "", x["flags"] or "")))

        r.section("D. the boards' leaders")
        show = {"top_buybacks": lambda x: "%s %s (%s, count %s)" % (x["ticker"], pc(x["buyback_yield_pct"]), usd(x["buyback_ttm_usd"]), pc(x["sh_yoy_pct"])),
                "largest_buybacks_usd": lambda x: "%s %s (count %s)" % (x["ticker"], usd(x["buyback_ttm_usd"]), pc(x["sh_yoy_pct"])),
                "shrinking_fastest": lambda x: "%s %s (buyback %s, cap %s)" % (x["ticker"], pc(x["sh_yoy_pct"]), usd(x["buyback_ttm_usd"]), usd(x["market_cap"])),
                "insider_conviction": lambda x: "%s bought %s by %s (count %s)" % (x["ticker"], usd(x["insider_buy_usd"]), x["insider_n_buyers"], pc(x["sh_yoy_pct"])),
                "mgmt_selling_into_buyback": lambda x: "%s sold %s, buyback %s" % (x["ticker"], usd(x["insider_sell_usd"]), pc(x["buyback_yield_pct"])),
                "sbc_washers": lambda x: "%s buyback %s, pay %s, sold %s, count %s" % (x["ticker"], usd(x["buyback_ttm_usd"]), usd(x["sbc_ttm_usd"]), usd(x["issuance_ttm_usd"]), pc(x["sh_yoy_pct"])),
                "top_diluters": lambda x: "%s %s (sold %s, cap %s)" % (x["ticker"], pc(x["sh_yoy_pct"]), usd(x["issuance_ttm_usd"]), usd(x["market_cap"])),
                "extreme_diluters": lambda x: "%s x%.1f (sold %s, cap %s, cash from operations %s) %s" % (x["ticker"], 1 + x["sh_yoy_pct"] / 100.0, usd(x["issuance_ttm_usd"]), usd(x["market_cap"]), usd(x["ocf_ttm_usd"]), x["flags"] or "")}
        for key, found in desk["boards"].items():
            r.log(clean("%-28s (%2d rows): %s" % (key, len(found), "; ".join(show[key](x) for x in found[:10]))))
        check(all(found for key, found in desk["boards"].items()), "every board has rows")

        spiral = sorted((x for x in fresh if "DEATH_SPIRAL" in x["flags"]), key=lambda x: -(x["market_cap"] or 0))
        r.log(clean("death spiral (%d), the largest: %s" % (len(spiral), "; ".join("%s x%.1f sold %s of cap %s, operations %s" % (
            x["ticker"], 1 + x["sh_yoy_pct"] / 100.0, usd(x["issuance_ttm_usd"]), usd(x["market_cap"]), usd(x["ocf_ttm_usd"])) for x in spiral[:10]))))
        bluff = sorted((x for x in fresh if "BUYBACK_BLUFF" in x["flags"]), key=lambda x: -(x["buyback_ttm_usd"] or 0))
        r.log(clean("buyback bluff (%d), the largest: %s" % (len(bluff), "; ".join("%s buyback %s, count %s" % (x["ticker"], usd(x["buyback_ttm_usd"]), pc(x["sh_yoy_pct"])) for x in bluff[:10]))))
        both = [x for x in fresh if x["sh_dil_yoy_pct"] is not None and x["sh_yoy_pct"] is not None]
        apart = sorted(both, key=lambda x: -abs(x["sh_dil_yoy_pct"] - x["sh_yoy_pct"]))
        r.log("basic and diluted counts both given for %d; more than 5 points apart on %d: %s" % (len(both), sum(1 for x in both if abs(x["sh_dil_yoy_pct"] - x["sh_yoy_pct"]) > 5),
              "; ".join("%s basic %s diluted %s" % (x["ticker"], pc(x["sh_yoy_pct"]), pc(x["sh_dil_yoy_pct"])) for x in apart[:8])))
        basis = {}
        for x in fresh:
            basis[x["sh_basis"]] = basis.get(x["sh_basis"], 0) + 1
        r.log("the count's basis: %s" % basis)
        nocap = [x for x in fresh if not x["market_cap"]]
        r.log("no market value for %d: %d have no close, %d no share count" % (len(nocap), sum(1 for x in nocap if not x["price"]), sum(1 for x in nocap if x["price"] and not x["shares_outstanding"])))
        r.section("E. what must hold")
        text = json.dumps(desk) + json.dumps(table)
        check(not re.search(r'"cik"|CIK\d|"accn"|\b\d{10}-\d{2}-\d{6}\b', text), "no filer number or filing number is copied")
        check(all(desk[k] is False for k in ("calls_eligible", "sizing_eligible", "forecast_qualified")), "the three eligibility marks are false")
        check(all(x["read"] == (None if x["sh_yoy_pct"] is None else L.B.read_of(x["sh_yoy_pct"])) for x in rows), "every read is its threshold on the share count")
        yo = [x["sh_yoy_pct"] for x in fresh if x["sh_yoy_pct"] is not None and not x["data_suspect"]]
        r.log("share count change over a year: median %s, 10th percentile %s, 90th %s" % (pc(statistics.median(yo), 2), pc(sorted(yo)[len(yo) // 10], 2), pc(sorted(yo)[len(yo) * 9 // 10], 2)))
        aapl = by.get("AAPL") or {}
        check(aapl.get("buyback_ttm_usd") and 60e9 <= aapl["buyback_ttm_usd"] <= 130e9 and -5 <= (aapl.get("sh_yoy_pct") or 0) <= -1,
              "Apple reads as its 10-K does: buyback %s, share count %s" % (usd(aapl.get("buyback_ttm_usd")), pc(aapl.get("sh_yoy_pct"), 2)))
        r.kv(seconds=round(took), rows=len(rows), companies=h["companies"], problems=len(fails))
        if not fails:
            r.ok("dry run clean: the desk can be built from the kept filings in %.0f s; nothing was written" % took)


if __name__ == "__main__":
    main()
