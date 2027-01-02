"""ops 7169 - first light of justhodl-sec-ratios. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand.  It asks the SEC for its daily index of the last fifty days and for the
     facts of the companies that filed (under the shared SEC client's declared name, a few requests a second), reads
     the copies the warehouse keeps, works out the ratios, and asks FMP for the ratios of 150 tickers to lay beside
     them (300 light requests).  It writes under data/warm/sec-ratios/ (closed to outsiders by ops 7167) and refreshes
     the copies of the companies that filed under data/xbrl-raw/.
  3. what it kept: the ratios of the largest companies beside FMP's, every field name (no identifier), a stranger
     asking for a document

A first run does not reach every company: the rest follow on the next nights, the largest first.
Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-sec-ratios" / "source"))
NAME = "ops_7169_sec_ratios_first_light"
FN = "justhodl-sec-ratios"
ROOT_KEY = "data/warm/sec-ratios/"
CORE = ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnEquityTTM", "returnOnAssetsTTM", "netProfitMarginTTM", "currentRatioTTM", "debtToEquityRatioTTM",
        "evToEBITDATTM", "freeCashFlowYieldTTM", "marketCap")


def names(x):
    """Every field NAME at any depth (values are not looked at)."""
    if isinstance(x, dict):
        for k, v in x.items():
            yield k
            yield from names(v)
    elif isinstance(x, list):
        for v in x:
            yield from names(v)


def main():
    import first_light_run as R

    def after(c):
        man = c.doc_of(ROOT_KEY + "manifest.json") or {}
        took, filings, ratios, beside = man.get("intake") or {}, man.get("filings") or {}, man.get("ratios") or {}, man.get("beside_fmp") or {}
        c.say("the run: version %s, price day %s, %s s, refused %s" % (man.get("version"), man.get("price_day"), man.get("seconds"), man.get("refused")))
        c.say("step 0 (the SEC): %s" % json.dumps(took))
        c.say("the copies kept: %s" % json.dumps(filings))
        c.say("ratios: %s" % json.dumps(ratios))
        c.say("beside FMP: %s" % json.dumps({k: v for k, v in beside.items() if k != "score"}))
        c.check(man.get("version") == "1.0.0" and not man.get("refused") and bool(man.get("price_day")), "the run kept its documents: nothing refused; prices of %s" % man.get("price_day"))
        c.check(took.get("with_a_file", 0) >= 25 and took.get("filers_due", 0) > 500 and took.get("new_facts", 0) + took.get("unchanged", 0) > 100 and took.get("not_fetched", 0) <= 0.05 * max(1, took.get("new_facts", 0)),
                "the SEC's daily index was read through %s (%d days with a file); of %d filers due, %d sent facts, %d were unchanged, %d could not be fetched, %d wait for the next run" % (
                    took.get("read_through"), took.get("with_a_file", 0), took.get("filers_due", 0), took.get("new_facts", 0), took.get("unchanged", 0), took.get("not_fetched", 0), took.get("left_for_the_next_run", 0)))
        c.check(filings.get("read", 0) > 300 and filings.get("unreadable", 0) == 0, "%d copies read (%d with nothing usable: foreign and new filers); %d wait for the next run" % (
            filings.get("read", 0), filings.get("nothing_usable", 0), filings.get("left_for_the_next_run", 0)))
        latest = c.doc_of(ROOT_KEY + "latest.json.gz") or {}
        rows = latest.get("tickers") or {}
        c.check(len(rows) == ratios.get("tickers") and len(rows) > 500 and latest.get("price_day") == man.get("price_day"), "latest.json.gz holds the ratios of %d tickers (%d with a market value), prices of %s" % (
            len(rows), ratios.get("with_a_market_value", 0), latest.get("price_day")))
        daily = c.doc_of(ROOT_KEY + "daily/%s.json.gz" % man.get("price_day")) or {}
        c.check(daily.get("tickers") == rows, "the day's own copy (daily/%s) is the same document" % man.get("price_day"))
        fund = (c.doc_of(ROOT_KEY + "fundamentals.json.gz") or {}).get("tickers") or {}
        state = c.doc_of(ROOT_KEY + "_state.json.gz") or {}
        c.check(len(fund) >= len(rows) and len(state.get("seen") or {}) > 300 and (state.get("intake") or {}).get("through") == took.get("read_through"),
                "the figures of %d tickers are kept; %d copies remembered as read; the index remembered as read through %s" % (len(fund), len(state.get("seen") or {}), (state.get("intake") or {}).get("through")))
        fields = Counter(k for doc in (latest, {"t": fund}, state, man) for k in names(doc) if not k.isupper())          # a ticker is written in capitals; a field name is not
        bad = sorted(k for k in fields if k.lower() in ("cik", "cusip", "isin", "figi", "lei", "sedol", "accession") or any(w in k.lower() for w in ("_figi", "cusip", "isin_")))
        c.check(not bad, "identifier fields in the four documents: %s" % (bad or "none"))
        c.say("   a ticker's fields: %s" % sorted(k for k in rows.get("AAPL", next(iter(rows.values()), {})) if k != "basis"))
        through = Counter(str(r["basis"]["twelve_months_to"])[:7] for r in rows.values())
        c.say("   the twelve months end in: %s; marked old: %d; shares from: %s" % (dict(sorted(through.items())[-7:]), sum(1 for r in rows.values() if r["basis"]["old"]),
                                                                                  dict(Counter(r["basis"]["shares_from"] for r in rows.values()))))
        for t in ("AAPL", "MSFT", "NVDA", "KO", "JPM", "WMT"):
            if t in rows:
                r, cmp_ = rows[t], ((state.get("beside") or {}).get(t) or {}).get("fields") or {}
                c.say("   %s (twelve months to %s, filed %s): P/E %s, P/S %s, P/B %s, ROE %s | FMP's: P/E %s, P/S %s, P/B %s, ROE %s" % (
                    t, r["basis"]["twelve_months_to"], r["basis"]["filed"], r.get("priceToEarningsRatioTTM"), r.get("priceToSalesRatioTTM"), r.get("priceToBookRatioTTM"), r.get("returnOnEquityTTM"),
                    (cmp_.get("priceToEarningsRatioTTM") or [None, None])[1], (cmp_.get("priceToSalesRatioTTM") or [None, None])[1], (cmp_.get("priceToBookRatioTTM") or [None, None])[1],
                    (cmp_.get("returnOnEquityTTM") or [None, None])[1]))
        score = beside.get("score") or {}
        for k in CORE:
            v = score.get(k)
            if v:
                c.say("   beside FMP, %-26s n %3d: within 2%% %3d, 5%% %3d, 10%% %3d; median %5.1f%% apart" % (k, v["n"], v["within_2"], v["within_5"], v["within_10"], v["median"]))
        core = [k for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM", "returnOnAssetsTTM", "netProfitMarginTTM") if k in score]
        c.check(beside.get("tickers_in_the_score", 0) >= 100 and len(core) == 5 and all(score[k]["within_10"] >= 0.6 * score[k]["n"] for k in core),
                "%d tickers were laid beside FMP's own ratios (%d requests, %d not answered); the core ratios are within 10%% on at least six in ten: %s" % (
                    beside.get("tickers_in_the_score", 0), beside.get("fmp_requests", 0), beside.get("not_answered", 0), {k: "%d/%d" % (score[k]["within_10"], score[k]["n"]) for k in core}))
        fresh, token, cut = 0, None, datetime.now(timezone.utc) - timedelta(minutes=40)
        while True:
            kw = {"Bucket": R.LIVE, "Prefix": "data/xbrl-raw/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = c.s3.list_objects_v2(**kw)
            fresh += sum(1 for o in page.get("Contents", []) if o["LastModified"] > cut)
            token = page.get("NextContinuationToken")
            if not token:
                break
        c.check(abs(fresh - took.get("new_facts", 0)) <= 5, "%d copies under data/xbrl-raw/ were refreshed in this run (%d filers sent new facts)" % (fresh, took.get("new_facts", 0)))
        for path in ("latest.json.gz", "manifest.json", "fundamentals.json.gz", "_state.json.gz"):
            try:
                with urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/" + ROOT_KEY + path, timeout=20) as resp:
                    got = resp.status
            except urllib.error.HTTPError as e:
                got = e.code
            except Exception as e:                           # noqa: BLE001
                got = type(e).__name__
            c.check(got == 403, "a stranger asking the bucket for %s is refused (HTTP %s)" % (path, got))
        c.kv.update(tickers=len(rows), filers_fetched=took.get("new_facts"), copies_read=filings.get("read"), left=filings.get("left_for_the_next_run"), seconds=man.get("seconds"))
    R.light(NAME, FN, ("lambda_function.py", "sr_build.py"), "7169 - the stock ratios from SEC filings, beside FMP's: first light", ROOT_KEY + "manifest.json", 890, None, after)


if __name__ == "__main__":
    main()
