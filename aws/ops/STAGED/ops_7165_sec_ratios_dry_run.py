#!/usr/bin/env python3
"""ops 7165 - justhodl-sec-ratios (the stock ratios from companies' own SEC filings): its dry run on the runner against
the live bucket, beside FMP's own ratios, field by field (nothing written).

Khalid, 2026-12-02: "Yes build the free ratios bank from SEC filings ... running beside FMP for a few weeks before
anything is switched."

  1. what the engine would read: the filings index, the raw company-facts files (how many, how large, how old), the
     newest whole-market price file, the shelf's share counts
  2. the engine's own dry run on 250 companies (the 120 largest and 130 picked at random): their twelve months, balance
     sheet and ratios, and FMP's ratios-ttm + key-metrics-ttm of the same tickers laid beside them
  3. the score, field by field; the furthest apart; and other ways a few ratios could be defined, scored the same way

READ-ONLY for the bucket: the engine's writer is replaced by one that raises.  FMP is asked two light requests a
ticker (500).  The FMP key is read from the parameter store and never logged; no address carrying it is logged.
No identifier is printed.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import random
import re
import resource
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ratios" / "source"))
NAME = "ops_7165_sec_ratios_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    from ops_report import report
    import lambda_function as E
    import sr_build as B

    def no_write(*a, **k):
        raise RuntimeError("a dry run wrote")
    E._put = no_write
    fails = []

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7165 - the ratios from SEC filings: dry run beside FMP's (nothing written), %s" % now.isoformat(timespec="minutes"))

        r.section("1. what the engine would read")
        index = (E._get(E.INDEX) or {}).get("tickers") or {}
        say("the filings index: %d tickers; an entry's fields: %s" % (len(index), sorted(next(iter(index.values()))) if index else None))
        sizes, token = [], None
        while True:
            kw = {"Bucket": E.S3_BUCKET, "Prefix": E.RAW_PREFIX, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = E.s3.list_objects_v2(**kw)
            sizes += [(o["Size"], (now - o["LastModified"]).days) for o in page.get("Contents", [])]
            token = page.get("NextContinuationToken")
            if not token:
                break
        sz = sorted(s for s, _ in sizes)
        ages = Counter(min(9, a // 7) for _, a in sizes)
        say("raw company-facts files: %d, %.1f GB in all; a file: median %.1f MB, nine in ten under %.1f MB, the largest %.0f MB; written this many weeks ago: %s" % (
            len(sz), sum(sz) / 1e9, sz[len(sz) // 2] / 1e6, sz[int(len(sz) * 0.9)] / 1e6, sz[-1] / 1e6, dict(sorted(ages.items()))))
        day, closes = E._prices(now)
        shelf = (E._get(E.SHELF_STATE) or {}).get("shares") or {}
        say("the newest whole-market price file: %s, %d closes; the shelf's share counts: %d tickers" % (day, len(closes), len(shelf)))
        check(bool(day) and len(closes) > 8000 and len(shelf) > 8000 and len(index) > 5000, "the three inputs are there")
        cap = {t: closes.get(E.spell(t), 0.0) * ((shelf.get(E.spell(t)) or {}).get("w") or 0.0) for t in index}
        ranked = sorted((t for t in cap if cap[t] > 0), key=lambda t: -cap[t])
        say("index tickers with a close and a share count: %d of %d; the largest: %s" % (len(ranked), len(index), ranked[:12]))
        random.seed(12)
        sample = ranked[:120] + random.sample(ranked[120:], 130)

        r.section("2. the engine's own dry run on 250 companies, FMP beside")
        t0 = time.time()
        out = E.lambda_handler({"dry_run": True, "tickers": sample, "beside": len(sample)}, None)
        took = time.time() - t0
        say("in %.0f s; peak memory %.0f MB; filings %s; ratios %s; FMP %s" % (took, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, json.dumps(out["filings"]), json.dumps(out["ratios"]),
                                                                             json.dumps({k: v for k, v in out["beside_fmp"].items() if k != "score"})))
        shown = out.get("shown") or {}
        got = {t: s for t, s in shown.items() if s.get("ratios")}
        check(out["filings"]["read"] >= 240 and len(got) >= 200 and not out.get("refused"), "figures for %d of %d companies; nothing refused (%s)" % (len(got), len(sample), out.get("refused")))
        through = Counter(str((s["figures"] or {}).get("through"))[:7] for s in got.values())
        forms = Counter(str((s["figures"] or {}).get("form")) for s in got.values())
        say("the twelve months end in: %s; the newest form used: %s; marked old: %d" % (dict(sorted(through.items())[-8:]), dict(forms.most_common(6)), sum(1 for s in got.values() if s["ratios"]["basis"]["old"])))
        say("shares from: %s" % dict(Counter(s["ratios"]["basis"]["shares_from"] for s in got.values())))
        none = sorted(t for t in sample if t not in got)
        say("no figures for: %s" % none[:40])
        fields = Counter(k for s in got.values() for k in s["ratios"] if k != "basis")
        say("fields given, by how many companies: %s" % dict(fields.most_common()))

        r.section("3. the score, field by field (percent apart from FMP's)")
        score = out["beside_fmp"]["score"]
        for k, v in sorted(score.items(), key=lambda kv: -kv[1]["n"]):
            say("   %-30s both give it for %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%% apart" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnEquityTTM", "evToEBITDATTM", "debtToEquityRatioTTM", "grossProfitMarginTTM", "currentRatioTTM", "marketCap", "freeCashFlowYieldTTM"):
            far = sorted(((abs(s["beside"][k][0] / s["beside"][k][1] - 1), t, s["beside"][k]) for t, s in got.items() if s.get("beside") and k in s["beside"]), reverse=True)[:7]
            say("   %s furthest apart (ticker, ours, FMP's, twelve months to): %s" % (k, [(t, v[0], v[1], got[t]["figures"]["through"]) for _, t, v in far]))
        large = [t for t in sample[:120] if t in got and got[t].get("beside")]
        ls = B.score([got[t]["beside"] for t in large])
        say("the 120 largest alone: %s" % {k: "%d/%d within 5%%, median %.1f%%" % (v["within_5"], v["n"], v["median"]) for k, v in ls.items() if k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnEquityTTM", "evToEBITDATTM", "debtToEquityRatioTTM", "marketCap")})

        r.section("4. other ways to define a ratio, scored the same way (only where FMP gives the field)")

        def trial(label, field, fn):
            d = []
            for t, s in got.items():
                theirs = ((s.get("beside") or {}).get(field) or [None, None])[1]
                try:
                    ours = fn(s["figures"], s["ratios"])
                except Exception:                            # noqa: BLE001
                    ours = None
                if ours is not None and theirs:
                    d.append(abs(ours / theirs - 1) * 100)
            d.sort()
            if d:
                say("   %-28s %-58s n %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%%" % (field, label, len(d), sum(1 for x in d if x <= 2), sum(1 for x in d if x <= 5), sum(1 for x in d if x <= 10), d[len(d) // 2]))
        fl = lambda f, n: (f.get("flows") or {}).get(n)                                 # noqa: E731
        st = lambda f, n: (f.get("stocks") or {}).get(n)                                # noqa: E731
        yb = lambda f, n: (f.get("year_before") or {}).get(n)                           # noqa: E731
        cap_of = lambda q: q.get("marketCap")                                           # noqa: E731
        price = lambda q: q["basis"]["price"]                                           # noqa: E731
        trial("price / diluted earnings per share (as built)", "priceToEarningsRatioTTM", lambda f, q: price(q) / fl(f, "eps_diluted"))
        trial("market value / net income", "priceToEarningsRatioTTM", lambda f, q: cap_of(q) / fl(f, "net_income"))
        trial("net income / equity at the end (as built)", "returnOnEquityTTM", lambda f, q: fl(f, "net_income") / st(f, "equity"))
        trial("net income / average equity", "returnOnEquityTTM", lambda f, q: fl(f, "net_income") / ((st(f, "equity") + yb(f, "equity")) / 2))
        trial("net income / assets at the end (as built)", "returnOnAssetsTTM", lambda f, q: fl(f, "net_income") / st(f, "assets"))
        trial("net income / average assets", "returnOnAssetsTTM", lambda f, q: fl(f, "net_income") / ((st(f, "assets") + yb(f, "assets")) / 2))
        trial("debt / equity (as built)", "debtToEquityRatioTTM", lambda f, q: B.total_debt(f) / st(f, "equity"))
        trial("debt with operating leases / equity", "debtToEquityRatioTTM", lambda f, q: B.total_debt(f, leases=True) / st(f, "equity"))
        trial("all liabilities / equity", "debtToEquityRatioTTM", lambda f, q: st(f, "liabilities") / st(f, "equity"))
        ebitda_a = lambda f: fl(f, "operating_income") + fl(f, "depreciation")           # noqa: E731
        ebitda_b = lambda f: fl(f, "net_income") + fl(f, "income_tax") + (fl(f, "interest_expense") or 0.0) + fl(f, "depreciation")   # noqa: E731
        ev = lambda f, q, leases, sti: cap_of(q) + B.total_debt(f, leases=leases) - st(f, "cash") - (st(f, "short_term_investments") if sti else 0.0)   # noqa: E731
        trial("value: + debt - cash (as built)", "enterpriseValueTTM", lambda f, q: ev(f, q, False, False))
        trial("value: + debt with leases - cash", "enterpriseValueTTM", lambda f, q: ev(f, q, True, False))
        trial("value: + debt - cash and short-term investments", "enterpriseValueTTM", lambda f, q: ev(f, q, False, True))
        trial("value / (operating income + depreciation) (as built)", "evToEBITDATTM", lambda f, q: ev(f, q, False, False) / ebitda_a(f))
        trial("value / (net income + tax + interest + depreciation)", "evToEBITDATTM", lambda f, q: ev(f, q, False, False) / ebitda_b(f))
        trial("value with leases / (net income + tax + interest + depr.)", "evToEBITDATTM", lambda f, q: ev(f, q, True, False) / ebitda_b(f))
        trial("(cash + short-term inv. + receivables) / current liab. (as built)", "quickRatioTTM", lambda f, q: (st(f, "cash") + st(f, "short_term_investments") + st(f, "receivables")) / st(f, "current_liabilities"))
        trial("(current assets - inventory) / current liabilities", "quickRatioTTM", lambda f, q: (st(f, "current_assets") - st(f, "inventory")) / st(f, "current_liabilities"))
        trial("dividends paid / market value (as built)", "dividendYieldTTM", lambda f, q: fl(f, "dividends_paid") / cap_of(q))
        trial("free cash flow / market value (as built)", "freeCashFlowYieldTTM", lambda f, q: (fl(f, "operating_cash_flow") - (fl(f, "capex") or 0.0)) / cap_of(q))
        trial("operating income / interest expense (as built)", "interestCoverageRatioTTM", lambda f, q: fl(f, "operating_income") / fl(f, "interest_expense"))
        trial("(pretax income + interest) / interest expense", "interestCoverageRatioTTM", lambda f, q: (fl(f, "pretax_income") + fl(f, "interest_expense")) / fl(f, "interest_expense"))
        for t in ("AAPL", "MSFT", "NVDA", "XOM", "JPM", "KO"):
            if t in shown:
                s = shown[t]
                say("   %s: figures %s" % (t, json.dumps({k: v for k, v in (s.get("figures") or {}).items() if k in ("through", "filed", "form", "balance_day", "flows", "cover_shares")})[:900]))
                say("      beside %s" % json.dumps(s.get("beside"))[:900])
        if fails:
            r.fail("%d check(s) failed" % len(fails))
        else:
            r.ok("the dry run is clean: nothing was written")


if __name__ == "__main__":
    main()
