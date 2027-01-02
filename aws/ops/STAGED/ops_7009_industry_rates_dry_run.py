"""ops 7009 - dry run on the runner: his company list read into a company-to-industry map, the EVA engine with a rule
for betas no cost of equity can be built on, and GF Value discounting at each company's industry cost of capital.

Khalid, 2026-11-28: "2- your call just implement what you think is best 3- replace its flat 9% with the industry cost
of capital now in the warehouse."

Nothing is written and no engine is invoked. The bank's run() is called with dry_run, narrowed to his one company
file, and an S3 client that refuses every write. The two engines' own functions are called here on what they read
from the warehouse.

Part 1  the bank 1.1.0: his company list (indname.xls) fetched once, the US-listed companies read from it, every
        industry checked against the banked US table, well-known companies looked up, peak memory. A new version
        of the bank derives every document again from the files it already holds: each is compared with the live
        one, and must differ in nothing but the version it names.
Part 2  EVA 1.3.0: the whole-market pass with every beta the company's own (the rule of 1.2.0) and with the rule
        (own if it lies between 0.2 and 3; else his industry's; else its sector peers'; else 1.0), on the premium,
        the risk-free rate and the credit spread of the engine's last run - so the two differ by the rule alone.
Part 3  GF Value 1.1.0: every company of the live document discounted again by the engine's own arithmetic, at 9%
        (which must reproduce the document to the rounding of the growth rate it stores) and at its industry's cost
        of capital. For Khalid's decision, not applied: what the industries that are mostly debt would give at his
        cost of equity instead.

Safe to run again; each run asks his server for one file.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import os
import re
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7009_industry_rates_dry_run"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
os.environ.setdefault("AWS_DEFAULT_REGION", REGION)
ONLY = [r"^indname\.xls$"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
KNOWN = ["AAPL", "MSFT", "NVDA", "GOOGL", "GOOG", "AMZN", "META", "BRK-B", "JPM", "XOM", "COP", "ALL", "LMT", "NOC", "WMT", "UNH", "TSLA", "V", "KO", "CVNA"]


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


def f2(x):
    return "–" if x is None else "%.2f" % x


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
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        r.heading("7009 - company list, beta rule and industry discount rates: dry run on the runner (nothing written), %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------------------------------- part 1
        r.section("1. The bank's own run, dry, narrowed to his company list")
        src = ROOT / "aws" / "lambdas" / "justhodl-damodaran" / "source"
        D = load("damodaran_engine", src / "lambda_function.py", [src])
        ro = ReadOnly(s3)
        lines = []
        summary, docs = D.run(ro, LIVE, dry_run=True, log=lines.append, budget=900, only=ONLY)
        say("the bank here: version %s" % D.VERSION)
        say("summary: %s" % json.dumps({k: summary.get(k) for k in ("ok", "seconds", "listed", "asked", "changed", "banked_bytes", "in_bank", "groups", "wrote", "wrote_keys", "peak_memory_mb", "companies", "trouble")}))
        ck(summary.get("ok") is True and not ro.writes, "the run finished and wrote nothing (%d writes refused)" % len(ro.writes))
        ck(summary.get("changed") == ["indname.xls"] and (summary.get("groups") or {}).get("company") == "derived",
           "his company list is the one file asked for and the one group derived: changed %s, groups %s" % (summary.get("changed"), summary.get("groups")))
        ck(summary.get("asked") == 1 and all(v == "derived" for v in (summary.get("groups") or {}).values()),
           "no other file of his is asked for; the new version derives every document again from the files the bank holds (%s)" % summary.get("groups"))
        for key in (D.PREMIUM_KEY, D.COUNTRY_KEY, D.INDUSTRY_KEY):
            was, now_ = get(key), json.loads(json.dumps(docs.get(key) or {}))
            diff = sorted(k for k in set(was) | set(now_) if k not in ("generated_at", "version") and was.get(k) != now_.get(k))
            ck(not diff and now_.get("version") == D.VERSION, "%s: derived again it says what the live document says, version aside%s" % (key, (" - differs in %s" % diff[:6]) if diff else ""))
        tabs = {k: v for k, v in docs.items() if "/tables/" in k}
        tdiff = []
        for k in sorted(tabs)[::12]:
            was, now_ = get(k), json.loads(json.dumps(tabs[k]))
            if any(was.get(f) != now_.get(f) for f in set(was) | set(now_) if f not in ("generated_at", "version")):
                tdiff.append(k)
        ck(len(tabs) >= 230 and not tdiff, "%d industry tables derived again; the %d compared with the live ones say the same%s" % (len(tabs), len(sorted(tabs)[::12]), (" except %s" % tdiff[:4]) if tdiff else ""))
        M = docs.get(D.COMPANY_KEY) or {}
        cmap = M.get("map") or {}
        say("the document it would write to %s: version %s, file %s, sheet %r, exchanges %s" % (D.COMPANY_KEY, M.get("version"), json.dumps(M.get("file")), M.get("sheet"), M.get("exchanges")))
        say("companies placed: %s in %s industries | on other exchanges, not read: %s | set aside (one ticker, two industries): %s %s" % (
            M.get("n"), M.get("industries"), M.get("on_other_exchanges"), len(M.get("set_aside_two_industries") or []), (M.get("set_aside_two_industries") or [])[:12]))
        say("industries his list uses that the banked US table does not have: %s" % M.get("industries_not_in_the_table"))
        ck(not D.COMPANY_KEY.startswith("data/") and not D.COMPANY_KEY.endswith((".json", ".html")), "the map's key is not one the bucket hands to a stranger (not under data/, not ending .json: ops 7011): %s" % D.COMPANY_KEY)
        ck((M.get("n") or 0) >= 4000 and (M.get("industries") or 0) >= 85, "the list places %s US-listed companies in %s industries" % (M.get("n"), M.get("industries")))
        ck(M.get("industries_not_in_the_table") == [], "every industry it uses is a row of the banked cost of capital table")
        ck((M.get("on_other_exchanges") or 0) > 30000, "the %s rows of other exchanges were not read as US companies" % M.get("on_other_exchanges"))
        esrc = ROOT / "aws" / "lambdas" / "justhodl-eva-spread" / "source"
        gsrc = ROOT / "aws" / "lambdas" / "justhodl-gf-value" / "source"
        os.environ.setdefault("FMP_KEY", "")
        E = load("eva_engine", esrc / "lambda_function.py", [ROOT / "aws" / "shared", esrc])
        bench = get(E._ind.BENCH_KEY)
        IND = E._ind.Industries(bench, M)
        say("the industry table in the warehouse: as of %s, %s industries with figures | the reader: ok %s, %s companies" % (IND.as_of, len(IND.rows), IND.ok, IND.companies))
        for t in KNOWN:
            i = IND.industry_of(t)
            say("  %-6s -> %-42s beta %s, cost of capital %s" % (t, i, f2(IND.figure(i, "beta", 0, 9)) if i else "–", ("%.2f%%" % (IND.figure(i, "cost_of_capital", 0, 1) * 100)) if i and IND.figure(i, "cost_of_capital", 0, 1) is not None else "–"))
        ck(re.search(r"oil|gas", IND.industry_of("COP") or "", re.I) is not None, "COP is ConocoPhillips' industry (%s), not the Frankfurt listing's" % IND.industry_of("COP"))
        ck(re.search(r"insur", IND.industry_of("ALL") or "", re.I) is not None, "ALL is Allstate's industry (%s), not the Sydney listing's" % IND.industry_of("ALL"))
        ck(IND.industry_of("GOOG") == IND.industry_of("GOOGL") and IND.industry_of("GOOGL") is not None and IND.industry_of("BRK-B") is not None,
           "a second share class is placed with its company: GOOG %s, BRK-B %s" % (IND.industry_of("GOOG"), IND.industry_of("BRK-B")))
        mk_beta, mk_coc = IND.market("beta", 0, 9), IND.market("cost_of_capital", 0, 1)
        say("the whole market in his table: beta %s, cost of capital %s" % (f2(mk_beta), "%.2f%%" % (mk_coc * 100) if mk_coc is not None else "–"))
        cocs = sorted((v.get("cost_of_capital"), k) for k, v in IND.rows.items() if isinstance(v.get("cost_of_capital"), (int, float)))
        say("cost of capital by industry: lowest %s | highest %s | median %.2f%%" % (
            "; ".join("%s %.2f%%" % (k, v * 100) for v, k in cocs[:4]), "; ".join("%s %.2f%%" % (k, v * 100) for v, k in cocs[-4:]), med([v for v, k in cocs]) * 100))
        r.kv(companies=M.get("n"), industries=M.get("industries"), peak_memory_mb=summary.get("peak_memory_mb"), seconds=summary.get("seconds"), megabytes=round((summary.get("banked_bytes") or 0) / 1e6, 1))
        ck((summary.get("peak_memory_mb") or 9999) < 350, "peak memory %s MB, inside the 512 MB the function has (the company list is read one sheet at a time)" % summary.get("peak_memory_mb"))

        # ------------------------------------------------------------------------------------------- part 2
        r.section("2. EVA: the whole-market pass with every beta the company's own, and with the rule")
        try:
            live = get("data/eva-spread.json")
            w = live.get("wacc_inputs") or {}
            rf, ig = w.get("risk_free_10y_pct"), w.get("ig_credit_spread_pct")
            say("the live document: generated %s, version %s | Rf %s, credit spread %s, premium %s (%s)" % (live.get("generated_at"), live.get("version"), rf, ig, w.get("equity_risk_premium_pct"), w.get("source_erp")))
            say("the engine here: version %s, factor book %s" % (E.VERSION, "available" if E.book_ok() else "absent"))
            prem = E.premium_from_bank(s3)
            E.set_premium(prem)
            say("premium of this run: %s" % json.dumps(prem))
            real = E.beta_for

            def off(symbol, sector, own):          # 1.2.0: whatever the book holds, and the industry only as a label
                return own, "own", IND.industry_of(symbol)

            E._INDUSTRIES["obj"] = IND
            E.beta_for = off
            before = E.market_pass(rf, ig)
            E.beta_for = real
            after = E.market_pass(rf, ig)
            lm = live.get("market") or {}
            say("live document's market block: %s valid, %s creators (%s%%), medians %s, regime %s" % (lm.get("n_valid"), lm.get("n_value_creators"), lm.get("pct_value_creators"), lm.get("medians"), lm.get("regime")))
            for tag, m in (("every beta the company's own", before), ("with the rule", after)):
                say("%s: %s valid, %s creators (%s%%), %s destroyers, medians %s, regime %s, super compounders %s" % (
                    tag, m.get("n_valid"), m.get("n_value_creators"), m.get("pct_value_creators"), m.get("n_value_destroyers"), m.get("medians"), m.get("regime"), m.get("n_super_compounders")))
            ck(before.get("available") and after.get("available") and before.get("n_valid") == after.get("n_valid") and (before.get("n_valid") or 0) > 300, "both passes ran on the same %s companies" % before.get("n_valid"))
            same_book = (lm.get("book_as_of") or {}) == (before.get("book_as_of") or {}) and w.get("equity_risk_premium_pct") == (prem or {}).get("pct")
            ck(not same_book or (lm.get("n_value_creators") == before.get("n_value_creators") and lm.get("medians") == before.get("medians")),
               "with the rule off the pass %s" % ("reproduces the live document's market block" if same_book else "runs on a newer factor book or premium than the live document's, so the two are not compared"))
            b = after.get("betas") or {}
            say("where the betas came from: %s | set aside: %s of %s | listed in the document: %s" % (b.get("counts"), b.get("n_replaced"), after.get("n_valid"), b.get("n_listed")))
            ck(sum((b.get("counts") or {}).values()) == after.get("n_valid") and (before.get("betas") or {}).get("n_replaced") == 0, "every company's beta has a source, and with the rule off none is replaced")
            ck(0 < (b.get("n_replaced") or 0) <= 0.15 * (after.get("n_valid") or 1), "the rule touches a minority: %s of %s" % (b.get("n_replaced"), after.get("n_valid")))
            say("sector peers' median usable beta: %s" % json.dumps(dict(sorted(E._SECTOR_BETA.items()))))

            rows = E._book.screen(lambda x: (x.get("mcap") or 0) >= E.MARKET_MIN_MCAP_USD and not x.get("is_adr") and x.get("roic") is not None and (x.get("invested_capital") or 0) > 0, fields=E.BOOK_FIELDS)
            rows.sort(key=lambda x: -(x.get("mcap") or 0))
            rows = rows[:E.MARKET_CANDIDATES]
            pair = []
            for x in rows:
                E.beta_for = off
                a = E._eva_spread_only(x["symbol"], x.get("sector"), rf, ig, x)
                E.beta_for = real
                c = E._eva_spread_only(x["symbol"], x.get("sector"), rf, ig, x)
                if a.get("ok") and c.get("ok"):
                    pair.append((x["symbol"], x.get("mcap") or 0, a, c))
            placed = sum(1 for s_, m_, a, c in pair if c["wacc_components"].get("industry"))
            say("companies his list places: %d of %d (%.1f%%); the largest it does not: %s" % (placed, len(pair), 100.0 * placed / max(1, len(pair)),
                ", ".join(s_ for s_, m_, a, c in pair if not c["wacc_components"].get("industry"))[:400]))
            ck(placed >= 0.85 * len(pair), "his list places at least 85%% of the companies of the pass (%d of %d)" % (placed, len(pair)))
            kept = [(s_, a, c) for s_, m_, a, c in pair if c["wacc_components"].get("beta_source") == "own"]
            moved = [(s_, m_, a, c) for s_, m_, a, c in pair if c["wacc_components"].get("beta_source") != "own"]
            ck(all(a["wacc_pct"] == c["wacc_pct"] and a["eva_spread_pct"] == c["eva_spread_pct"] for s_, a, c in kept),
               "a company whose own beta is used has the same cost of capital and spread as before: %d of %d" % (len(kept), len(pair)))
            ck(all(E.BETA_LOW <= c["wacc_components"]["beta"] <= E.BETA_HIGH for s_, m_, a, c in pair), "after the rule every beta lies between %s and %s" % (E.BETA_LOW, E.BETA_HIGH))
            wb, wa = [a["wacc_pct"] for s_, m_, a, c in pair], [c["wacc_pct"] for s_, m_, a, c in pair]
            say("cost of capital across the pass: before %.2f%% to %.2f%% (median %.2f%%, %d below the risk-free rate, %d negative) | after %.2f%% to %.2f%% (median %.2f%%, %d below the risk-free rate, %d negative)" % (
                min(wb), max(wb), med(wb), sum(1 for x in wb if x < rf), sum(1 for x in wb if x < 0), min(wa), max(wa), med(wa), sum(1 for x in wa if x < rf), sum(1 for x in wa if x < 0)))
            ck(min(wa) > 0, "no company is left with a negative cost of capital (lowest %.2f%%)" % min(wa))
            say("by where the beta came from: %s" % json.dumps({k: sum(1 for s_, m_, a, c in moved if c["wacc_components"].get("beta_source") == k) for k in ("industry", "sector peers", "market")}))
            say("the largest companies whose beta is replaced (own -> used, from; cost of capital, spread):")
            for s_, m_, a, c in moved[:28]:
                k = c["wacc_components"]
                say("  %-6s $%6.1fB  beta %7s -> %.3f  %-12s %-38s cost of capital %6.2f%% -> %5.2f%%  spread %7.2f -> %7.2f" % (
                    s_, m_ / 1e9, "none" if k.get("beta_own") is None else "%.3f" % k["beta_own"], k["beta"], k.get("beta_source"), (k.get("industry") or "not in his list")[:38], a["wacc_pct"], c["wacc_pct"], a["eva_spread_pct"], c["eva_spread_pct"]))
            crossed_up = [s_ for s_, m_, a, c in moved if a["eva_spread_pct"] <= 0 < c["eva_spread_pct"]]
            crossed_dn = [s_ for s_, m_, a, c in moved if a["eva_spread_pct"] > 0 >= c["eva_spread_pct"]]
            say("turn from below their cost of capital to above it: %d %s | the other way: %d %s" % (len(crossed_up), crossed_up[:20], len(crossed_dn), crossed_dn[:20]))
            say("top ten by spread before: %s" % ", ".join("%s %.1f" % (x["ticker"], x["eva_spread_pct"]) for x in (before.get("top_25_eva_spread") or [])[:10]))
            say("top ten by spread after:  %s" % ", ".join("%s %.1f" % (x["ticker"], x["eva_spread_pct"]) for x in (after.get("top_25_eva_spread") or [])[:10]))
            say("worst ten before: %s" % ", ".join("%s %.1f" % (x["ticker"], x["eva_spread_pct"]) for x in (before.get("bottom_10_destroyers") or [])[:10]))
            say("worst ten after:  %s" % ", ".join("%s %.1f" % (x["ticker"], x["eva_spread_pct"]) for x in (after.get("bottom_10_destroyers") or [])[:10]))
            fifty = []
            for sym, sector in E.STATIC_TOP50_SPX:
                row = E._book.lookup(sym, fields=E.BOOK_FIELDS) if E.book_ok() else None
                if not row:
                    continue
                E.beta_for = off
                a = E._eva_spread_only(sym, sector, rf, ig, row)
                E.beta_for = real
                c = E._eva_spread_only(sym, sector, rf, ig, row)
                if a.get("ok") and c.get("ok"):
                    fifty.append((sym, a, c))
            ch = [(s_, a, c) for s_, a, c in fifty if c["wacc_components"].get("beta_source") != "own"]
            say("the engine's fifty (%d in the book): %d betas replaced %s; creators %d before, %d after; median cost of capital %.2f%% -> %.2f%%; median spread %.2f -> %.2f" % (
                len(fifty), len(ch), ["%s %s -> %.3f (%s)" % (s_, c["wacc_components"].get("beta_own"), c["wacc_components"]["beta"], c["wacc_components"].get("beta_source")) for s_, a, c in ch],
                sum(1 for s_, a, c in fifty if a["value_creator"]), sum(1 for s_, a, c in fifty if c["value_creator"]),
                med([a["wacc_pct"] for s_, a, c in fifty]), med([c["wacc_pct"] for s_, a, c in fifty]), med([a["eva_spread_pct"] for s_, a, c in fifty]), med([c["eva_spread_pct"] for s_, a, c in fifty])))
            r.kv(eva_companies=len(pair), eva_placed=placed, eva_betas_replaced=len(moved), eva_creators_before=before.get("n_value_creators"), eva_creators_after=after.get("n_value_creators"),
                 eva_median_wacc_before=round(med(wb), 2), eva_median_wacc_after=round(med(wa), 2), eva_lowest_wacc_before=round(min(wb), 2), eva_lowest_wacc_after=round(min(wa), 2))
        except Exception as e:  # noqa: BLE001
            ck(False, "the EVA comparison stopped: %s: %s" % (type(e).__name__, str(e)[:300]))
        finally:
            E._INDUSTRIES["obj"] = None

        # ------------------------------------------------------------------------------------------- part 3
        r.section("3. GF Value: every company of the live document, at 9% and at its industry's cost of capital")
        try:
            G = load("gf_value_engine", gsrc / "lambda_function.py", [ROOT / "aws" / "shared", gsrc])
            gl = get("data/gf-value.json")
            allr = gl.get("all_tickers") or []
            say("the live document: generated %s, version %s, %s companies, %s, median margin of safety %s%% | deep value %s, undervalued %s, fair %s, modestly over %s, significantly over %s" % (
                gl.get("generated_at"), gl.get("version"), len(allr), gl.get("universe_state"), gl.get("universe_median_mos_pct"), gl.get("n_deep_value"), gl.get("n_undervalued"), gl.get("n_fair"),
                gl.get("n_modestly_overvalued"), gl.get("n_significantly_overvalued")))
            say("the engine here: version %s; weights %s; ten years of cash flow and %sx the tenth, growth held between %s%% and %s%%" % (G.VERSION, G.COMP_WEIGHTS, G.TERMINAL_MULTIPLE, G.GROWTH_CAP_MIN * 100, G.GROWTH_CAP_MAX * 100))
            G._INDUSTRIES["obj"] = G._ind.Industries(bench, M)

            def again(row, rate):
                """(dcf per share, composite, margin of safety, rating) by the engine's own functions, or None when the engine would drop the company."""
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

            repro = bad = 0
            out = []
            for row in allr:
                flat = again(row, 0.09)
                near = lambda x, y: abs(x - y) <= max(0.011, 0.001 * abs(y))        # the document stores growth to two places of a percent
                if flat and near(flat[1], row["gf_value"]) and (row.get("dcf_fair_value") is None or (flat[0] is not None and near(flat[0], row["dcf_fair_value"]))) and flat[3] == row["rating"]:
                    repro += 1
                else:
                    bad += 1
                    if bad <= 4:
                        say("  not reproduced at 9%%: %s document %s / %s / %s, here %s" % (row.get("ticker"), row.get("dcf_fair_value"), row.get("gf_value"), row.get("rating"), flat))
                rate, src_, industry = G.discount_rate(row["ticker"])
                new = again(row, rate if isinstance(row.get("dcf_meta"), dict) else None)
                out.append((row, rate, src_, industry, new))
            ck(bad == 0, "at 9%% the arithmetic here reproduces the live document for %d of %d companies (DCF and composite to a tenth of a percent, and the rating)" % (repro, len(allr)))
            with_dcf = [(row, rate, s_, i_, new) for row, rate, s_, i_, new in out if isinstance(row.get("dcf_meta"), dict)]
            say("companies with a DCF lens: %d of %d (the others keep their value: the rate does not enter their lenses; one whose cash flow gave no positive value at 9%% may gain the lens on a real run)" % (len(with_dcf), len(out)))
            cnt = {}
            for row, rate, s_, i_, new in with_dcf:
                cnt[s_] = cnt.get(s_, 0) + 1
            rates = sorted(rate for row, rate, s_, i_, new in with_dcf)
            say("rates: %s | lowest %.2f%%, median %.2f%%, highest %.2f%% | above the old 9%%: %d, below: %d" % (cnt, rates[0] * 100, rates[len(rates) // 2] * 100, rates[-1] * 100, sum(1 for x in rates if x > 0.09), sum(1 for x in rates if x < 0.09)))
            ck(cnt.get("fixed", 0) == 0 and cnt.get("industry", 0) >= 0.9 * len(with_dcf), "no company falls back to the flat 9%%, and at least nine in ten get their own industry's rate (%s)" % cnt)
            by_ind = {}
            for row, rate, s_, i_, new in with_dcf:
                by_ind.setdefault((i_ or "(not placed: whole market)", rate), []).append(row["ticker"])
            say("the industries with most companies: %s" % "; ".join("%s %.2f%% (%d)" % (k[0], k[1] * 100, len(v)) for k, v in sorted(by_ind.items(), key=lambda kv: -len(kv[1]))[:14]))
            say("not placed by his list (whole market's rate): %s" % ", ".join(sorted(row["ticker"] for row, rate, s_, i_, new in with_dcf if s_ == "market" and not i_)))
            dropped = [row["ticker"] for row, rate, s_, i_, new in out if new is None]
            say("companies the engine's own sanity bound would now drop (value more than twenty times the price or the reverse): %s" % dropped)
            alive = [(row, rate, s_, i_, new) for row, rate, s_, i_, new in out if new is not None]
            names = ["DEEP_VALUE", "MODESTLY_UNDERVALUED", "FAIR", "MODESTLY_OVERVALUED", "SIGNIFICANTLY_OVERVALUED"]
            cb = {k: sum(1 for row in allr if row["rating"] == k) for k in names}
            ca = {k: sum(1 for row, rate, s_, i_, new in alive if new[3] == k) for k in names}
            mb, ma = med([row["margin_of_safety_pct"] for row in allr]), med([new[2] for row, rate, s_, i_, new in alive])

            def state(m):
                return "MARKET_DEEP_VALUE" if m >= 15 else "MARKET_UNDERVALUED" if m >= 5 else "MARKET_FAIR" if m >= -5 else "MARKET_MODESTLY_OVERVALUED" if m >= -20 else "MARKET_SIGNIFICANTLY_OVERVALUED"
            say("ratings at 9%%:              %s | median margin of safety %.1f%% | %s" % (cb, mb, state(mb)))
            say("ratings at industry rates: %s | median margin of safety %.1f%% | %s" % (ca, ma, state(ma)))
            say("the message the engine sends when five or more companies are deep value: %s at 9%%, %s at industry rates" % ("sent" if cb["DEEP_VALUE"] >= 5 else "not sent", "sent" if ca["DEEP_VALUE"] >= 5 else "not sent"))
            ratio = [new[0] / row["dcf_fair_value"] for row, rate, s_, i_, new in with_dcf if new and new[0] and row.get("dcf_fair_value")]
            say("the DCF value per share: median %.2f times what it was (from %.2f to %.2f times)" % (med(ratio), min(ratio), max(ratio)))
            gr = [new[1] / row["gf_value"] for row, rate, s_, i_, new in alive]
            say("the composite value: median %.2f times what it was (from %.2f to %.2f); unchanged for %d companies (held by the five-year price range, or no DCF lens)" % (med(gr), min(gr), max(gr), sum(1 for x in gr if abs(x - 1) < 1e-9)))
            changed = [(row, rate, s_, i_, new) for row, rate, s_, i_, new in alive if new[3] != row["rating"]]
            order = {k: i for i, k in enumerate(names)}
            say("companies whose rating changes: %d of %d (%d to a cheaper band, %d to a dearer one)" % (len(changed), len(alive), sum(1 for row, rate, s_, i_, new in changed if order[new[3]] < order[row["rating"]]),
                                                                                                   sum(1 for row, rate, s_, i_, new in changed if order[new[3]] > order[row["rating"]])))
            say("the largest moves in margin of safety:")
            for row, rate, s_, i_, new in sorted(alive, key=lambda t: -abs(t[4][2] - t[0]["margin_of_safety_pct"]))[:14]:
                say("  %-6s %-36s rate %5.2f%%  DCF %9s -> %9s  value %9.2f -> %9.2f  margin %6.1f%% -> %6.1f%%  %s -> %s" % (
                    row["ticker"], (i_ or "whole market")[:36], rate * 100, row.get("dcf_fair_value"), new[0], row["gf_value"], new[1], row["margin_of_safety_pct"], new[2], row["rating"], new[3]))
            say("well-known companies:")
            for row, rate, s_, i_, new in out:
                if row["ticker"] in ("AAPL", "MSFT", "NVDA", "GOOGL", "AMZN", "META", "JPM", "XOM", "WMT", "KO", "UNH", "TSLA") and new:
                    say("  %-6s %-36s rate %5.2f%%  DCF %9s -> %9s  value %9.2f -> %9.2f  margin %6.1f%% -> %6.1f%%  %s -> %s" % (
                        row["ticker"], (i_ or "whole market")[:36], rate * 100, row.get("dcf_fair_value"), new[0], row["gf_value"], new[1], row["margin_of_safety_pct"], new[2], row["rating"], new[3]))
            top_b = [row["ticker"] for row in sorted(allr, key=lambda x: -x["margin_of_safety_pct"])[:10]]
            top_a = [row["ticker"] for row, rate, s_, i_, new in sorted(alive, key=lambda t: -t[4][2])[:10]]
            say("ten deepest value at 9%%:              %s" % ", ".join(top_b))
            say("ten deepest value at industry rates: %s" % ", ".join(top_a))
            # for his decision, not applied: the industries that are mostly debt, at his cost of equity
            rowsb = G._INDUSTRIES["obj"].rows
            lev = {k: v for k, v in rowsb.items() if isinstance(v.get("equity_weight"), (int, float)) and v["equity_weight"] < 0.5 and isinstance(v.get("cost_of_equity"), (int, float)) and not k.startswith("Total Market")}
            n_in = {k: sum(1 for row, rate, s_, i_, new in with_dcf if i_ == k and s_ == "industry") for k in lev}
            say("industries where debt is more than half of capital in his table (%d; %d of the companies above): %s" % (len(lev), sum(n_in.values()), "; ".join(
                "%s: equity %.0f%% of capital, cost of capital %.2f%%, cost of equity %.2f%% (%d)" % (k, v["equity_weight"] * 100, v["cost_of_capital"] * 100, v["cost_of_equity"] * 100, n_in[k]) for k, v in sorted(lev.items(), key=lambda kv: -n_in[kv[0]]) if n_in[k])))
            alt = []
            for row, rate, s_, i_, new in out:
                if new is None:
                    continue
                if i_ in lev and s_ == "industry" and isinstance(row.get("dcf_meta"), dict):
                    alt.append((row, again(row, round(lev[i_]["cost_of_equity"], 4))))
                else:
                    alt.append((row, new))
            alt = [(row, x) for row, x in alt if x is not None]
            cc = {k: sum(1 for row, x in alt if x[3] == k) for k in names}
            mc = med([x[2] for row, x in alt])
            say("not applied - if those industries were discounted at his cost of equity instead: ratings %s | median margin of safety %.1f%% | %s" % (cc, mc, state(mc)))
            ck(all(G.RATE_LOW <= rate <= G.RATE_HIGH for row, rate, s_, i_, new in with_dcf), "every rate used is a cost of capital (between %.0f%% and %.0f%%)" % (G.RATE_LOW * 100, G.RATE_HIGH * 100))
            ck(len(dropped) <= 0.02 * len(out), "the engine's sanity bound drops at most a handful (%d of %d)" % (len(dropped), len(out)))
            r.kv(gfv_companies=len(out), gfv_with_dcf=len(with_dcf), gfv_rate_median=round(rates[len(rates) // 2] * 100, 2), gfv_median_mos_before=round(mb, 1), gfv_median_mos_after=round(ma, 1),
                 gfv_rating_changes=len(changed), gfv_deep_value_before=cb["DEEP_VALUE"], gfv_deep_value_after=ca["DEEP_VALUE"], gfv_state_after=state(ma))
        except Exception as e:  # noqa: BLE001
            ck(False, "the GF Value comparison stopped: %s: %s" % (type(e).__name__, str(e)[:300]))

        r.kv(failed_checks=len(fails), writes=len(ro.writes))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("dry run complete: nothing written, no engine invoked")


if __name__ == "__main__":
    main()
