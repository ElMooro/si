"""ops 7015 - dry run on the runner: the companies his list calls financial, and GF Value discounting them at their
industry's cost of equity.

Khalid, 2026-11-28 10:20 CT: "I trust your call ... Do whats best". ops 7012 asked his own list: its Primary Sector
column calls nine industries Financials (banks, insurers, brokers, asset managers, financial services) - the firms he
values on their equity, at the cost of equity, because their debt is raw material and not financing.

Nothing is written and no engine is invoked.

Part 1  the bank 1.2.0, dry, narrowed to his company list (which the bank already holds: his server is asked only
        whether it changed): the map with its list of financial companies; the industries they sit in; every other
        document derived again and compared with the live one (nothing but the version may differ).
Part 2  GF Value 1.2.0: every company of the live document discounted again by the engine's own arithmetic at the
        rate the document says it used (which must reproduce the document) and at the rate of the new rule.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import importlib.util
import json
import os
import re
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7015_financial_companies_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
os.environ.setdefault("AWS_DEFAULT_REGION", REGION)
ONLY = [r"^indname\.xls$"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
KNOWN = ["V", "MA", "JPM", "BAC", "GS", "MS", "BLK", "BRK-B", "AXP", "PYPL", "COIN", "SCHW", "PGR", "MET", "SPGI", "CME", "AAPL", "PLD", "AMT", "CMCSA", "XOM"]
NINE = ["Bank (Money Center)", "Banks (Regional)", "Brokerage & Investment Banking", "Financial Svcs. (Non-bank & Insurance)", "Insurance (General)", "Insurance (Life)",
        "Insurance (Prop/Cas.)", "Investments & Asset Management", "Reinsurance"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def load(name, path, extra):
    for p in extra:
        if str(p) not in sys.path:
            sys.path.insert(0, str(p))
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class ReadOnly:
    """The warehouse, for reading. A write is a failed dry run."""
    def __init__(self, s3):
        self._s3, self.writes = s3, []

    def get_object(self, **kw):
        return self._s3.get_object(**kw)

    def put_object(self, **kw):
        self.writes.append(kw.get("Key"))
        raise AssertionError("a dry run tried to write %s" % kw.get("Key"))

    copy_object = put_object


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def ck(ok, text):
            say(("✅ " if ok else "✗ ") + text)
            if not ok:
                fails.append(text)

        def get(key):
            raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("7015 - financial companies at the cost of equity: dry run on the runner (nothing written), %s" % now.isoformat(timespec="minutes"))

        r.section("1. The bank's own run, dry: which companies his list calls financial")
        src = ROOT / "aws" / "lambdas" / "justhodl-damodaran" / "source"
        D = load("damodaran_engine", src / "lambda_function.py", [src])
        ro = ReadOnly(s3)
        lines = []
        summary, docs = D.run(ro, LIVE, dry_run=True, log=lines.append, budget=900, only=ONLY)
        say("the bank here: version %s | summary: %s" % (D.VERSION, json.dumps({k: summary.get(k) for k in ("ok", "seconds", "listed", "asked", "changed", "unchanged", "banked_bytes", "groups", "wrote", "peak_memory_mb", "companies", "trouble")})))
        ck(summary.get("ok") is True and not ro.writes and not summary.get("trouble"), "the run finished and wrote nothing (%d writes refused)" % len(ro.writes))
        ck(not summary.get("changed") and (summary.get("banked_bytes") or 0) == 0, "his file has not changed since it was banked: nothing was fetched again (asked %s, unchanged %s)" % (summary.get("asked"), summary.get("unchanged")))
        ck(all(v == "derived" for v in (summary.get("groups") or {}).values()), "the new version derives every document again from the files the bank holds (%s)" % summary.get("groups"))
        for key in (D.PREMIUM_KEY, D.COUNTRY_KEY, D.INDUSTRY_KEY):
            was, now_ = get(key), json.loads(json.dumps(docs.get(key) or {}))
            diff = sorted(k for k in set(was) | set(now_) if k not in ("generated_at", "version") and was.get(k) != now_.get(k))
            ck(not diff and now_.get("version") == D.VERSION, "%s: derived again it says what the live document says, version aside%s" % (key, (" - differs in %s" % diff[:6]) if diff else ""))
        M, live_map = docs.get(D.COMPANY_KEY) or {}, get(D.COMPANY_KEY)
        ck(M.get("map") == live_map.get("map") and M.get("n") == live_map.get("n"), "the map of %s companies to their industries is the live one, unchanged" % M.get("n"))
        fin = M.get("financial") or []
        say("rule: %s" % M.get("financial_rule"))
        say("financial companies: %s of %s | the industries where every company is one: %s" % (M.get("n_financial"), M.get("n"), M.get("financial_industries")))
        mixed = {i: d for i, d in (M.get("sectors") or {}).items() if "Financials" in d["sectors"] and len(d["sectors"]) > 1}
        say("industries that hold some financial companies and some that are not: %s" % json.dumps(mixed))
        by_ind = {}
        for t in fin:
            by_ind[M["map"][t]] = by_ind.get(M["map"][t], 0) + 1
        say("financial companies by industry: %s" % json.dumps(dict(sorted(by_ind.items(), key=lambda kv: -kv[1]))))
        ck(M.get("financial_industries") == NINE, "the industries wholly financial in his list are the nine ops 7012 read")
        ck(len(fin) == M.get("n_financial") and 600 <= len(fin) <= 1000 and all(t in M["map"] for t in fin) and fin == sorted(set(fin)), "%d financial companies, each in the map, none twice" % len(fin))
        ck(not D.COMPANY_KEY.endswith((".json", ".html")) and not D.COMPANY_KEY.startswith("data/"), "the list is written into the private map only (%s)" % D.COMPANY_KEY)
        gsrc = ROOT / "aws" / "lambdas" / "justhodl-gf-value" / "source"
        os.environ.setdefault("FMP_KEY", "")
        G = load("gf_value_engine", gsrc / "lambda_function.py", [ROOT / "aws" / "shared", gsrc])
        bench = get(G._ind.BENCH_KEY)
        OLD, NEW = G._ind.Industries(bench, live_map), G._ind.Industries(bench, M)
        ck(not OLD.financial and len(NEW.financial) == len(fin), "the reader: a map from before the list marks no company financial (%d); the new one %d" % (len(OLD.financial), len(NEW.financial)))
        for t in KNOWN:
            i = NEW.industry_of(t)
            say("  %-6s %-40s financial %-5s cost of capital %s, cost of equity %s" % (t, i, NEW.is_financial(t), ("%.2f%%" % (NEW.figure(i, "cost_of_capital", 0, 1) * 100)) if i else "–", ("%.2f%%" % (NEW.figure(i, "cost_of_equity", 0, 1) * 100)) if i else "–"))
        ck(all(NEW.is_financial(t) for t in ("V", "MA", "JPM", "BAC", "GS", "BLK", "PGR", "MET", "SCHW")) and not any(NEW.is_financial(t) for t in ("AAPL", "PLD", "AMT", "CMCSA", "XOM")),
           "banks, insurers, brokers, asset managers and card networks are financial; a phone maker, a warehouse landlord, a tower company, a cable company and an oil major are not")
        r.kv(companies=M.get("n"), financial=len(fin), peak_memory_mb=summary.get("peak_memory_mb"), seconds=summary.get("seconds"))

        r.section("2. GF Value: the live document, at the rates it used and at the rates of the new rule")
        try:
            gl = get("data/gf-value.json")
            allr = gl.get("all_tickers") or []
            names = ["DEEP_VALUE", "MODESTLY_UNDERVALUED", "FAIR", "MODESTLY_OVERVALUED", "SIGNIFICANTLY_OVERVALUED"]
            say("the live document: generated %s, version %s, %s companies, %s, median margin of safety %s%% | discounting %s" % (
                gl.get("generated_at"), gl.get("version"), len(allr), gl.get("universe_state"), gl.get("universe_median_mos_pct"), json.dumps((gl.get("discounting") or {}).get("counts"))))
            say("the engine here: version %s" % G.VERSION)

            def again(row, rate):
                meta = row.get("dcf_meta") if isinstance(row.get("dcf_meta"), dict) else None
                dcf = row.get("dcf_fair_value")
                if meta and rate is not None:
                    per = (G.dcf_enterprise_value(meta["fcf_ttm"], meta["growth_used"] / 100.0, rate) - (meta.get("net_debt") or 0)) / meta["shares"]
                    dcf = round(per, 2) if per > 0 else None
                gf, n, lenses = G.composite_value(dcf, row.get("evebit_fair_value"), row.get("graham_number"), row.get("price_5yr_low"), row.get("price_5yr_high"))
                price = row.get("price")
                if not gf or not price or max(price, gf) / min(price, gf) > 20:
                    return None
                mos = max(-95.0, min(95.0, round((gf - price) / gf * 100, 1)))
                return dcf, gf, mos, G.rating(mos), n

            near = lambda x, y, scale=None: abs(x - y) <= max(0.011, 0.001 * abs(scale if scale is not None else y))        # the document stores growth to two places of a percent

            def per_share_before_debt(meta):
                """The size the rounding of growth acts on: a DCF of $0.38 a share can be what is left of $160 of enterprise value after its debt."""
                return G.dcf_enterprise_value(meta["fcf_ttm"], meta["growth_used"] / 100.0, meta["wacc"]) / meta["shares"]
            G._INDUSTRIES["obj"] = NEW
            bad, out = 0, []
            for row in allr:
                meta = row.get("dcf_meta") if isinstance(row.get("dcf_meta"), dict) else None
                same = again(row, meta["wacc"] if meta else None)
                if not (same and near(same[1], row["gf_value"]) and (row.get("dcf_fair_value") is None or (same[0] is not None and near(same[0], row["dcf_fair_value"], per_share_before_debt(meta)))) and same[3] == row["rating"]):
                    bad += 1
                    if bad <= 4:
                        say("  not reproduced: %s document %s / %s / %s, here %s" % (row.get("ticker"), row.get("dcf_fair_value"), row.get("gf_value"), row.get("rating"), same))
                rate, src_, industry = G.discount_rate(row["ticker"])
                out.append((row, meta, rate, src_, industry, again(row, rate if meta else None)))
            ck(bad == 0, "at the rate each company's row names, the arithmetic here reproduces the live document for %d of %d companies (to a tenth of a percent of the value before debt, and the rating)" % (len(allr) - bad, len(allr)))
            with_dcf = [x for x in out if x[1]]
            moved = [x for x in with_dcf if abs(x[2] - x[1]["wacc"]) > 1e-9]
            kept = [x for x in with_dcf if abs(x[2] - x[1]["wacc"]) <= 1e-9]
            cnt = {}
            for row, meta, rate, src_, industry, new in with_dcf:
                cnt[src_] = cnt.get(src_, 0) + 1
            say("rates under the new rule: %s | %d companies change rate, %d keep theirs" % (cnt, len(moved), len(kept)))
            ck(all(src_ == "industry equity" and NEW.is_financial(row["ticker"]) for row, meta, rate, src_, industry, new in moved) and len(moved) == cnt.get("industry equity", 0),
               "every company whose rate changes is one his list calls financial, and every financial company with a DCF changes (%d)" % len(moved))
            same_kept = sum(1 for row, meta, rate, src_, industry, new in kept if new is not None and near(new[1], row["gf_value"]) and new[3] == row["rating"])
            ck(same_kept == len(kept), "a company that keeps its rate keeps its value and its rating: %d of %d" % (same_kept, len(kept)))
            ck(all(abs(rate - NEW.figure(industry, "cost_of_equity", 0, 1)) < 0.00006 and rate >= meta["wacc"] - 1e-9 for row, meta, rate, src_, industry, new in moved),
               "each is now discounted at his cost of equity for its industry, which is never below the cost of capital it replaces")
            byi = {}
            for row, meta, rate, src_, industry, new in moved:
                byi.setdefault((industry, meta["wacc"], rate), []).append(row["ticker"])
            for (industry, was, rate), ts in sorted(byi.items(), key=lambda kv: -len(kv[1])):
                say("  %-40s %5.2f%% -> %5.2f%%  %2d: %s" % (industry, was * 100, rate * 100, len(ts), " ".join(sorted(ts))))
            alive = [x for x in out if x[5] is not None]
            dropped = [x[0]["ticker"] for x in out if x[5] is None]
            cb = {k: sum(1 for row in allr if row["rating"] == k) for k in names}
            ca = {k: sum(1 for x in alive if x[5][3] == k) for k in names}
            mb, ma = med([row["margin_of_safety_pct"] for row in allr]), med([x[5][2] for x in alive])

            def state(m):
                return "MARKET_DEEP_VALUE" if m >= 15 else "MARKET_UNDERVALUED" if m >= 5 else "MARKET_FAIR" if m >= -5 else "MARKET_MODESTLY_OVERVALUED" if m >= -20 else "MARKET_SIGNIFICANTLY_OVERVALUED"
            say("ratings now (every company at its industry's cost of capital): %s | median margin of safety %.1f%% | %s" % (cb, mb, state(mb)))
            say("ratings with financial companies at the cost of equity:        %s | median margin of safety %.1f%% | %s" % (ca, ma, state(ma)))
            say("dropped by the engine's sanity bound: %s | the message at five or more deep value: %s now, %s after" % (dropped, "sent" if cb["DEEP_VALUE"] >= 5 else "not sent", "sent" if ca["DEEP_VALUE"] >= 5 else "not sent"))
            fm = [x for x in moved if x[5]]
            say("among the %d financial companies: DCF per share a median %.2f times what it was (%.2f to %.2f); composite a median %.2f times (%.2f to %.2f); median margin of safety %.1f%% -> %.1f%%" % (
                len(fm), med([x[5][0] / x[0]["dcf_fair_value"] for x in fm if x[5][0] and x[0].get("dcf_fair_value")]), min(x[5][0] / x[0]["dcf_fair_value"] for x in fm if x[5][0] and x[0].get("dcf_fair_value")),
                max(x[5][0] / x[0]["dcf_fair_value"] for x in fm if x[5][0] and x[0].get("dcf_fair_value")), med([x[5][1] / x[0]["gf_value"] for x in fm]), min(x[5][1] / x[0]["gf_value"] for x in fm), max(x[5][1] / x[0]["gf_value"] for x in fm),
                med([x[0]["margin_of_safety_pct"] for x in fm]), med([x[5][2] for x in fm])))
            lost = [x[0]["ticker"] for x in moved if x[5] is None or (x[0].get("dcf_fair_value") and not x[5][0])]
            say("financial companies whose DCF is no longer positive at the cost of equity (the lens falls away, as it does for any company whose cash flows do not cover its debt): %s" % lost)
            ch = [x for x in alive if x[5][3] != x[0]["rating"]]
            say("ratings that change: %d of %d" % (len(ch), len(alive)))
            for row, meta, rate, src_, industry, new in sorted(moved, key=lambda x: -abs((x[5][2] if x[5] else -95) - x[0]["margin_of_safety_pct"]))[:24]:
                say("  %-6s %-38s %5.2f%% -> %5.2f%%  DCF %9s -> %9s  value %9.2f -> %9s  margin %6.1f%% -> %6s  %s -> %s" % (
                    row["ticker"], (industry or "")[:38], meta["wacc"] * 100, rate * 100, row.get("dcf_fair_value"), new[0] if new else None, row["gf_value"], ("%.2f" % new[1]) if new else "–",
                    row["margin_of_safety_pct"], ("%.1f%%" % new[2]) if new else "–", row["rating"], new[3] if new else "dropped"))
            say("ten deepest value now:   %s" % ", ".join(row["ticker"] for row in sorted(allr, key=lambda x: -x["margin_of_safety_pct"])[:10]))
            say("ten deepest value after: %s" % ", ".join(x[0]["ticker"] for x in sorted(alive, key=lambda x: -x[5][2])[:10]))
            ck(not dropped, "no company falls out of the document")
            ck(all(G.RATE_LOW <= x[2] <= G.RATE_HIGH for x in with_dcf) and not cnt.get("fixed"), "every rate is one of his figures between %.0f%% and %.0f%%; none falls back to 9%%" % (G.RATE_LOW * 100, G.RATE_HIGH * 100))
            r.kv(gfv_companies=len(out), gfv_with_dcf=len(with_dcf), gfv_financial=len(moved), gfv_median_mos_now=round(mb, 1), gfv_median_mos_after=round(ma, 1),
                 gfv_rating_changes=len(ch), gfv_deep_value_now=cb["DEEP_VALUE"], gfv_deep_value_after=ca["DEEP_VALUE"], gfv_state_after=state(ma))
        except Exception as e:  # noqa: BLE001
            ck(False, "the GF Value comparison stopped: %s: %s" % (type(e).__name__, str(e)[:300]))
        finally:
            G._INDUSTRIES["obj"] = None

        r.kv(failed_checks=len(fails), writes=len(ro.writes))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("dry run complete: nothing written, no engine invoked")


if __name__ == "__main__":
    main()
