#!/usr/bin/env python3
"""ops 7166 - justhodl-sec-ratios: the second dry run, after what ops 7165 showed was built in (nothing written).

  1. the engine's dry run on 164 companies (the 80 largest, 80 at random, and four that stood out), FMP beside: the
     score field by field, on US filers only; return on equity defined four ways
  2. why a company gave no figures (XOM): its periods as the SEC's document holds them (dates and forms only)
  3. step 0 on its own: the SEC's daily index read from the runner, 25 filers' facts fetched fresh, and how far their
     twelve months move forward against the copy the warehouse keeps

READ-ONLY for the bucket: the engine's writer is replaced by one that raises, and a dry run puts no copy back.  FMP is
asked two light requests a ticker (about 330); the SEC is asked for its daily index of the last days and 25 filers'
facts, under the declared client name of the shared SEC client (never printed).  No key and no identifier is logged.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import random
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ratios" / "source"))
NAME = "ops_7166_sec_ratios_second_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"CIK\d{6,10}"), "CIK***")]
MAIN = ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnEquityTTM", "returnOnAssetsTTM", "evToEBITDATTM", "debtToEquityRatioTTM", "enterpriseValueTTM", "marketCap",
        "grossProfitMarginTTM", "operatingProfitMarginTTM", "netProfitMarginTTM", "currentRatioTTM", "quickRatioTTM", "freeCashFlowYieldTTM", "dividendYieldTTM", "interestCoverageRatioTTM", "netDebtToEBITDATTM")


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
        today = now.date().isoformat()
        r.heading("7166 - the ratios from SEC filings: second dry run (nothing written), %s" % now.isoformat(timespec="minutes"))
        index = (E._get(E.INDEX) or {}).get("tickers") or {}
        day, closes = E._prices(now)
        shelf = (E._get(E.SHELF_STATE) or {}).get("shares") or {}
        cap = {t: closes.get(E.spell(t), 0.0) * ((shelf.get(E.spell(t)) or {}).get("w") or 0.0) for t in index}
        ranked = sorted((t for t in cap if cap[t] > 0), key=lambda t: -cap[t])
        random.seed(21)
        sample = sorted(set(ranked[:80] + random.sample(ranked[80:], 80) + ["XOM", "JPM", "KO", "NVDA"]))

        r.section("1. the dry run on %d companies, FMP beside" % len(sample))
        t0 = time.time()
        out = E.lambda_handler({"dry_run": True, "tickers": sample, "beside": len(sample)}, None)
        say("in %.0f s; filings %s; ratios %s; FMP %s" % (time.time() - t0, json.dumps(out["filings"]), json.dumps(out["ratios"]), json.dumps({k: v for k, v in out["beside_fmp"].items() if k != "score"})))
        shown = out.get("shown") or {}
        got = {t: s for t, s in shown.items() if s.get("ratios")}
        check(len(got) >= 100 and not out.get("refused"), "ratios for %d US filers of %d companies asked; left out: %s" % (len(got), len(sample), out["ratios"].get("left_out")))
        through = Counter(str(s["figures"]["through"])[:7] for s in got.values())
        say("the twelve months end in: %s; forms %s" % (dict(sorted(through.items())), dict(Counter(s["figures"].get("form") for s in got.values()))))
        score = out["beside_fmp"]["score"]
        for k in MAIN:
            v = score.get(k)
            if v:
                say("   %-28s both give it for %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%% apart" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        newest = max(through)
        fresh = [t for t, s in got.items() if str(s["figures"]["through"])[:7] >= "2026-08" and s.get("beside")]
        fs = B.score([got[t]["beside"] for t in fresh])
        say("only the %d companies whose copy holds their newest quarter (twelve months to 2026-08 or later):" % len(fresh))
        for k in MAIN:
            v = fs.get(k)
            if v:
                say("   %-28s n %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%%" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "debtToEquityRatioTTM", "evToEBITDATTM", "freeCashFlowYieldTTM", "grossProfitMarginTTM"):
            far = sorted(((abs(got[t]["beside"][k][0] / got[t]["beside"][k][1] - 1), t, got[t]["beside"][k]) for t in fresh if k in got[t]["beside"]), reverse=True)[:6]
            say("   %s furthest apart among those (ticker, ours, FMP's): %s" % (k, [(t, v[0], v[1]) for _, t, v in far]))

        def trial(label, field, fn, names):
            d = []
            for t in names:
                s = got[t]
                theirs = ((s.get("beside") or {}).get(field) or [None, None])[1]
                try:
                    ours = fn(s["figures"])
                except Exception:                            # noqa: BLE001
                    ours = None
                if ours is not None and theirs:
                    d.append(abs(ours / theirs - 1) * 100)
            d.sort()
            if d:
                say("   %-20s %-52s n %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%%" % (field, label, len(d), sum(1 for x in d if x <= 2), sum(1 for x in d if x <= 5), sum(1 for x in d if x <= 10), d[len(d) // 2]))
        ni = lambda f: f["flows"]["net_income"]                                          # noqa: E731
        trial("net income / equity at the end (as built)", "returnOnEquityTTM", lambda f: ni(f) / f["stocks"]["equity"], fresh)
        trial("net income / average of 2 quarter-ends", "returnOnEquityTTM", lambda f: ni(f) / B.average_equity(f, 2), fresh)
        trial("net income / average of 4 quarter-ends", "returnOnEquityTTM", lambda f: ni(f) / B.average_equity(f, 4), fresh)
        trial("net income / average of 5 quarter-ends", "returnOnEquityTTM", lambda f: ni(f) / B.average_equity(f, 5), fresh)
        trial("net income / average of the end and a year before", "returnOnEquityTTM", lambda f: ni(f) / ((f["stocks"]["equity"] + f["year_before"]["equity"]) / 2), fresh)
        for t in ("AAPL", "MSFT"):
            if t in got:
                say("   %s equity by quarter-end: %s; return on equity ours %s, FMP's %s" % (t, got[t]["figures"].get("equity_by_quarter"), got[t]["ratios"].get("returnOnEquityTTM"), (got[t].get("beside") or {}).get("returnOnEquityTTM")))

        r.section("2. a company that gave no figures")
        for t in [x for x in ("XOM", "JPM") if x in index]:
            facts = E._get(E.RAW % int(index[t]["cik"]))
            f = B.fundamentals(facts) if facts else None
            say("%s: figures %s" % (t, json.dumps({k: v for k, v in (f or {}).items() if k in ("through", "filed", "form", "flows")})[:500]))
            for tag in ("NetIncomeLoss", "Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "EarningsPerShareDiluted"):
                units = ((((facts or {}).get("facts") or {}).get("us-gaap") or {}).get(tag) or {}).get("units") or {}
                for unit, rows in units.items():
                    rows = sorted((o for o in rows if o.get("start")), key=lambda o: (str(o.get("end")), str(o.get("start"))))
                    say("   %s [%s]: %d periods; the newest: %s" % (tag, unit, len(rows), [(o.get("start"), o.get("end"), o.get("form"), o.get("filed")) for o in rows[-7:]]))
            if facts:
                per, tag = B.durations(facts, B.FLOWS["net_income"])
                years = sorted(k for k in per if 350 <= B.days(*k) <= 380)
                say("   net income: tag %s, %d periods kept, full years %s, the twelve months %s" % (tag, len(per), years[-3:], B.ttm(per)[:2]))

        r.section("3. step 0 on its own: who filed, and their facts fresh from the SEC (25 filers; no copy put back)")
        t0 = time.time()
        got0 = E.lambda_handler({"dry_run": True, "intake": 25, "max_copies": 0}, None)
        acc = got0.get("intake") or {}
        say("in %.0f s: %s" % (time.time() - t0, json.dumps({k: v for k, v in acc.items() if k != "shown"})))
        days_ok = [d for d, s in acc.get("index_days_read") or [] if s == 200]
        check(len(days_ok) >= 20 and acc.get("filers_due", 0) > 100, "the SEC's daily index was read for %d days with filings (of %d days asked); %d of our filers filed a 10-K or 10-Q in them" % (
            len(days_ok), len(acc.get("index_days_read") or []), acc.get("filers_due", 0)))
        check(acc.get("new_facts", 0) + acc.get("unchanged", 0) >= 20, "of 25 filers asked: %d sent new facts, %d unchanged since the copy, %d not fetched" % (acc.get("new_facts", 0), acc.get("unchanged", 0), acc.get("not_fetched", 0)))
        moved = []
        for t, fresh_f in (acc.get("shown") or {}).items():
            kept = E._get(E.RAW % int(index[t]["cik"])) if t in index else None
            old = B.fundamentals(kept) if kept else None
            moved.append((t, (old or {}).get("through"), (fresh_f or {}).get("through"), (fresh_f or {}).get("form")))
        say("their twelve months (ticker, as the copy has it, fresh from the SEC, form): %s" % moved)
        say("   moved forward: %d of %d" % (sum(1 for _, a, b, _ in moved if a and b and b > a), len(moved)))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
        else:
            r.ok("the second dry run is clean: nothing was written")


if __name__ == "__main__":
    main()
