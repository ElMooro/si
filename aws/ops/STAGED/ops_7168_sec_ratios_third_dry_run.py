#!/usr/bin/env python3
"""ops 7168 - justhodl-sec-ratios: the third dry run, on the code as it will be deployed (nothing written).

  1. step 0 on its own, after ops 7166 showed the SEC answers 403 (not 404) for a day without an index file: the last
     fifty days of the daily index, the filers due, 30 of them fetched fresh, and how far their twelve months move
     forward against the copy the warehouse keeps
  2. the 70 largest US filers, FMP beside: the score field by field (return on equity now over four quarter-ends)

READ-ONLY for the bucket: the engine's writer is replaced by one that raises, and a dry run puts no copy back.  The
SEC is asked for about 35 small index files and 30 filers' facts under the shared SEC client's declared name (never
printed); FMP for two light requests a ticker (140).  No key and no identifier is logged.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ratios" / "source"))
NAME = "ops_7168_sec_ratios_third_dry_run"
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
        r.heading("7168 - the ratios from SEC filings: third dry run (nothing written), %s" % now.isoformat(timespec="minutes"))
        index = (E._get(E.INDEX) or {}).get("tickers") or {}

        r.section("1. step 0: who filed in the last fifty days, and 30 filers' facts fresh from the SEC")
        t0 = time.time()
        got0 = E.lambda_handler({"dry_run": True, "intake": 30, "max_copies": 0}, None)
        acc = got0.get("intake") or {}
        say("in %.0f s: %s" % (time.time() - t0, json.dumps({k: v for k, v in acc.items() if k != "shown"})))
        check(acc.get("with_a_file", 0) >= 25 and acc.get("read_through", "") >= (now.date().isoformat()[:8] + "01")[:7] and acc.get("filers_due", 0) > 500,
              "the daily index: %d weekdays asked, %d with a file, other answers %s, read through %s; %d of our filers filed a 10-K or 10-Q in them" % (
                  acc.get("index_days_asked", 0), acc.get("with_a_file", 0), acc.get("other_answers"), acc.get("read_through"), acc.get("filers_due", 0)))
        check(acc.get("new_facts", 0) + acc.get("unchanged", 0) >= 27, "of 30 filers asked: %d sent facts, %d unchanged since the copy, %d not fetched" % (acc.get("new_facts", 0), acc.get("unchanged", 0), acc.get("not_fetched", 0)))
        moved = []
        for t, fresh_f in (acc.get("shown") or {}).items():
            kept = E._get(E.RAW % int(index[t]["cik"])) if t in index else None
            old = B.fundamentals(kept) if kept else None
            moved.append((t, (old or {}).get("through"), (fresh_f or {}).get("through")))
        say("their twelve months (ticker, as the copy has it, fresh from the SEC): %s" % moved)
        say("   moved forward: %d of %d shown" % (sum(1 for _, a, b in moved if a and b and b > a), len(moved)))

        r.section("2. the 70 largest US filers, FMP beside")
        day, closes = E._prices(now)
        shelf = (E._get(E.SHELF_STATE) or {}).get("shares") or {}
        cap = {t: closes.get(E.spell(t), 0.0) * ((shelf.get(E.spell(t)) or {}).get("w") or 0.0) for t in index}
        ranked = sorted((t for t in cap if cap[t] > 0), key=lambda t: -cap[t])
        sample = ranked[:110]
        out = E.lambda_handler({"dry_run": True, "tickers": sample, "beside": 70}, None)
        shown = out.get("shown") or {}
        got = {t: s for t, s in shown.items() if s.get("ratios") and s.get("beside")}
        say("ratios %s; FMP %s" % (json.dumps(out["ratios"]), json.dumps({k: v for k, v in out["beside_fmp"].items() if k != "score"})))
        say("the twelve months end in: %s" % dict(sorted(Counter(str(s["figures"]["through"])[:7] for s in got.values()).items())))
        fresh = [t for t, s in got.items() if str(s["figures"]["through"])[:7] >= "2026-08"]
        for label, names in (("all %d laid beside FMP" % len(got), list(got)), ("the %d whose copy holds their newest quarter" % len(fresh), fresh)):
            sc = B.score([got[t]["beside"] for t in names])
            say(label + ":")
            for k in MAIN:
                v = sc.get(k)
                if v:
                    say("   %-28s n %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%%" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        sc = B.score([got[t]["beside"] for t in fresh])
        core = [k for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnEquityTTM", "returnOnAssetsTTM", "netProfitMarginTTM", "currentRatioTTM") if k in sc]
        check(len(fresh) >= 25 and all(sc[k]["within_5"] >= 0.7 * sc[k]["n"] for k in core), "where the filing is current, the core ratios are within 5%% of FMP's on at least seven companies in ten: %s" % {
            k: "%d/%d" % (sc[k]["within_5"], sc[k]["n"]) for k in core})
        for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "returnOnEquityTTM", "debtToEquityRatioTTM"):
            far = sorted(((abs(got[t]["beside"][k][0] / got[t]["beside"][k][1] - 1), t, got[t]["beside"][k]) for t in fresh if k in got[t]["beside"]), reverse=True)[:6]
            say("   %s furthest apart among the current ones (ticker, ours, FMP's): %s" % (k, [(t, v[0], v[1]) for _, t, v in far]))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
        else:
            r.ok("the third dry run is clean: nothing was written")


if __name__ == "__main__":
    main()
