#!/usr/bin/env python3
"""ops 7161 - the two top-ups of the stand-in's shelf, run dry on the runner against the live bucket (nothing written).

  A. justhodl-reference-shelf 1.0.0 (NEW): the list of US listings and every ticker's details document, from Nasdaq
     Trader's directory, companies' filings with the SEC and the funds' ledger.  Its own dry run; every document it
     would keep is looked at (no identifier, counts beside Massive's own); the stand-in answers a few tickers from the
     documents built, beside Massive's live answer; then the list as it would be the day Massive stops.
  B. justhodl-exchange-bars 1.1.0: the whole coin market.  Its own dry run on the 40 most traded coins of Massive's day
     files (FMP asked for those only), and the day file built from them beside Massive's own of the same day.

READ-ONLY for the bucket: both engines' writers are replaced by one that raises.  Providers asked: Massive (8 light
reference requests, key sent as a header) and FMP (the coins bank's own dry run: about fifty short requests).  Keys are
read from the parameter store and never logged; no address carrying one is logged.  Identifier values are never printed.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import importlib.util
import io
import json
import re
import resource
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-reference-shelf" / "source"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-exchange-bars" / "source"))
NAME = "ops_7161_shelf_topups_dry_run"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"(Bearer\s+)\S+", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
SHOW = ["AAPL", "MSFT", "BRK.B", "GOOGL", "JPM", "SPY", "QQQ", "TLT"]
STABLES = {"USDT", "USDC", "DAI", "BUSD", "TUSD", "USDP", "FDUSD", "PYUSD", "GUSD", "USDD", "FRAX", "LUSD", "EURT", "EURS", "USTC", "USDE", "CRVUSD", "USDL"}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def load(name, folder):
    spec = importlib.util.spec_from_file_location(name, str(ROOT / "aws" / "lambdas" / folder / "source" / "lambda_function.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from ops_report import report
    import rs_build as RB
    import xb_build as XB
    import massive_standin as MS
    R = load("reference_shelf_engine", "justhodl-reference-shelf")
    X = load("exchange_bars_engine", "justhodl-exchange-bars")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    fails = []

    def no_write(*a, **k):
        raise RuntimeError("a dry run wrote")
    R._put = no_write
    X._put = no_write

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def massive(url):
            time.sleep(0.6)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__

        now = datetime.now(timezone.utc)
        r.heading("7161 - the shelf's top-ups: dry runs on the runner (nothing written), %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ A. the list and the details
        r.section("A1. justhodl-reference-shelf: its own dry run")
        built, bases, lists = {}, {}, []
        real_details, real_new, real_list, real_base = RB.details, RB.details_new, RB.the_list, RB.base_of

        def keep_details(results, cur):
            doc = real_details(results, cur)
            built[doc["results"]["ticker"]] = (doc, cur)
            return doc

        def keep_new(row):
            doc = real_new(row)
            built[doc["results"]["ticker"]] = (doc, None)
            return doc

        def keep_list(*a, **k):
            rows, account = real_list(*a, **k)
            lists.append(rows)
            return rows, account

        def keep_base(results, read_day):
            base = real_base(results, read_day)
            bases[results.get("ticker")] = dict(base, kind=results.get("type"))
            return base
        RB.details, RB.details_new, RB.the_list, RB.base_of = keep_details, keep_new, keep_list, keep_base
        t0 = time.time()
        try:
            out = R.lambda_handler({"dry_run": True, "show": SHOW}, None)
        except Exception as e:                               # noqa: BLE001
            out = None
            check(False, "the dry run raised %s: %s" % (type(e).__name__, clean(e)[:300]))
        if out:
            lst, det = out["list"], out["details"]
            say("in %.0f s on the runner; peak memory %.0f MB" % (time.time() - t0, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024))
            say("the list: %s" % json.dumps({k: v for k, v in lst.items() if k not in ("new_e_g", "gone_e_g")}))
            say("details: %s" % json.dumps({k: v for k, v in det.items() if k != "shown"}))
            check(out["not_written"] == [] and lst["from"] == "massive" and not lst["frozen"], "nothing refused; Massive feeds the bank, so the list is Massive's own (%d rows)" % lst.get("rows", 0))
            check(det["massive_documents_read"] >= 0.99 * det["tickers"], "Massive's documents read for %d of %d tickers" % (det["massive_documents_read"], det["tickers"]))
            def names(x):                                    # every field NAME at any depth (a ticker is called CIK; "advertising" holds "isin": values are not looked at)
                if isinstance(x, dict):
                    for k, v in x.items():
                        yield k
                        yield from names(v)
                elif isinstance(x, list):
                    for v in x:
                        yield from names(v)
            fields = Counter(k for d, _ in built.values() for k in names(d))
            bad = sorted(k for k in fields if k.lower() in RB.IDENTIFIERS or any(w in k.lower() for w in ("figi", "cusip", "isin", "sedol")) or k.lower() == "cik")
            check(len(built) == det["tickers"] and not bad, "%d documents built; identifier fields in them: %s (field names: %s)" % (len(built), bad or "none", sorted(fields)))
            rows = lists[0] if lists else []
            check(rows and not any(k in row for row in rows for k in RB.IDENTIFIERS), "the list's %d rows carry no identifier; fields %s" % (len(rows), sorted({k for row in rows for k in row})))
            moved = {t: (doc, cur) for t, (doc, cur) in built.items() if cur and cur.get("s") in ("sec", "ledger")}
            for source, field, name in (("sec", "w", "weighted_shares_outstanding"), ("ledger", "c", "share_class_shares_outstanding")):
                d = sorted(abs(cur[field] / bases[t][field] - 1) * 100 for t, (doc, cur) in moved.items() if cur["s"] == source and bases.get(t, {}).get(field))
                if d:
                    say("counts taken from %s: %d tickers; against Massive's own (as last read): median %.2f%% apart, nine in ten within %.2f%%, the furthest %.1f%%" % (
                        {"sec": "a filing with the SEC", "ledger": "the funds' ledger"}[source], len(d), d[len(d) // 2], d[int(len(d) * 0.9)], d[-1]))
                eg = [(t, bases[t][field], cur[field], cur["d"], bases[t]["d"]) for t, (doc, cur) in sorted(moved.items()) if cur["s"] == source][:6]
                say("   e.g. (ticker, Massive's, ours, as of, Massive read it) %s" % eg)
            held = [(t, round(cur["held"][0]), cur.get("w") or cur.get("c"), cur["held"][1]) for t, (doc, cur) in sorted(built.items()) if cur and cur.get("held")]
            say("held (a newer count too far from the kept one; Massive's stays): %d, by source %s; e.g. %s" % (len(held), dict(Counter(h[3].split()[0] for h in held)), held[:8]))
            for t in SHOW:
                s = (det.get("shown") or {}).get(t) or {}
                res = (s.get("document") or {}).get("results") or {}
                say("   %s %s: weighted %s, one class %s, market cap %s | kept %s | filed %s | ledger %s" % (t, res.get("type"), res.get("weighted_shares_outstanding"), res.get("share_class_shares_outstanding"),
                                                                                                    res.get("market_cap"), (s.get("document") or {}).get("kept"), s.get("filed"), s.get("ledger")))

            r.section("A2. the stand-in answers from the documents built, beside Massive's live answer")
            shelf = {"%sticker-details/%s.json.gz" % (R.SHELF, t): gzip.compress(RB.encode(doc)) for t, (doc, _) in built.items() if t in SHOW}
            shelf[R.SHELF + R.LIST] = gzip.compress(RB.encode({"results": rows, "count": len(rows), "status": "OK"}))
            real = MS._s3()

            class Shelf:
                def get_object(self, Bucket, Key):
                    if Key in shelf:
                        return {"Body": io.BytesIO(shelf[Key]), "LastModified": now}
                    return real.get_object(Bucket=Bucket, Key=Key)
            MS._s3 = lambda: Shelf()
            try:
                for t in SHOW:
                    raw = MS.stand_in("https://api.polygon.io/v3/reference/tickers/%s?apiKey=REHEARSAL" % t, now)
                    ours = (json.loads(raw) if raw else {}) or {}
                    live, err = massive("https://api.polygon.io/v3/reference/tickers/%s" % t)
                    a, b = ours.get("results") or {}, (live or {}).get("results") or {}
                    same = [k for k in ("name", "type", "primary_exchange", "list_date", "sic_description", "total_employees") if a.get(k) == b.get(k)]
                    def off(k):
                        return "%.2f%%" % (abs(a[k] / b[k] - 1) * 100) if a.get(k) and b.get(k) else ("both none" if not a.get(k) and not b.get(k) else "ours %s, Massive %s" % (a.get(k), b.get(k)))
                    check(bool(a) and (ours.get("stand_in") or {}).get("source") == "shelf ticker-details" and len(same) == 6 and not any(k in a for k in RB.IDENTIFIERS),
                          "%s: answered from the shelf%s; six plain fields equal Massive's live answer: %d; weighted shares %s apart, one class %s, market cap %s (%s)" % (
                              t, "" if not err else " (Massive: %s)" % err, len(same), off("weighted_shares_outstanding"), off("share_class_shares_outstanding"), off("market_cap"), (ours.get("stand_in") or {}).get("market_cap")))
                url = "https://api.polygon.io/v3/reference/tickers?market=stocks&type=ADRC&active=true&limit=1000&apiKey=REHEARSAL"
                ours = json.loads(MS.stand_in(url, now) or b"{}")
                live, err = massive(url.replace("&apiKey=REHEARSAL", ""))
                a, b = [x["ticker"] for x in ours.get("results") or []], [x["ticker"] for x in (live or {}).get("results") or []]
                check(a and a == b and (ours.get("stand_in") or {}).get("source") == "shelf tickers-stocks-active/latest",
                      "the list of depositary receipts from the shelf: %d tickers, Massive live %d%s, the same in the same order: %s" % (len(a), len(b), " (%s)" % err if err else "", a == b))
            finally:
                MS._s3 = lambda: real

            r.section("A3. the list as it would be the day Massive stops (rehearsed: as if the bank's list were frozen)")
            lists.clear()
            fz = R.lambda_handler({"dry_run": True, "as_if_frozen": True, "list_only": True}, None)["list"]
            say(json.dumps(fz))
            cmp_ = fz.get("beside_the_directory") or {}
            check(fz["from"] == "directory" and not fz.get("refused") and fz["rows"] >= 13000, "the directory gives a list of %d tickers; %d rows are Massive's own, %d new from the directory, %d gone" % (
                fz["rows"], fz.get("rows_massive_gave", 0), fz.get("new_from_the_directory", 0), fz.get("gone", 0)))
            say("the name rule for a NEW listing, scored on the %d tickers both lists hold: Massive's type on %d (%.1f%%); the exchange on %d" % (
                cmp_.get("on_both", 0), cmp_.get("type_rule_agrees", 0), 100.0 * cmp_.get("type_rule_agrees", 0) / max(1, cmp_.get("on_both", 1)), cmp_.get("exchange_agrees", 0)))
        RB.details, RB.details_new, RB.the_list, RB.base_of = real_details, real_new, real_list, real_base

        # ------------------------------------------------------------------ B. the coin market
        r.section("B. justhodl-exchange-bars 1.1.0: its own dry run on the 40 most traded coins of Massive's day files")
        files = {}
        real_file = XB.day_file

        def keep_file(day, kept, coins):
            doc, n = real_file(day, kept, coins)
            files[day] = doc
            return doc, n
        XB.day_file = keep_file
        t0 = time.time()
        try:
            out = X.lambda_handler({"dry_run": True, "limit": 40}, None)
        except Exception as e:                               # noqa: BLE001
            out = None
            check(False, "the coins bank's dry run raised %s: %s" % (type(e).__name__, clean(e)[:300]))
        XB.day_file = real_file
        if out:
            market, syms = out["coin_market"], out["symbols"]
            say("in %.0f s; FMP requests %d; symbols %d; the market read from Massive's files %s" % (time.time() - t0, out["fmp_requests"], len(syms), market["read_from"]))
            kinds = Counter("left to the price bank" if v.get("left_to_the_price_bank") else "no history at FMP" if v.get("no_history_since") else "not read" if v.get("not_read") else
                            "refused" if v.get("refused") else "waiting" if v.get("waiting") else "kept" for v in syms.values())
            say("what happened to each: %s" % dict(kinds))
            say("   no history at FMP: %s | not read: %s | refused: %s | a first fill that starts after a unit slip: %s" % (
                sorted(s for s, v in syms.items() if v.get("no_history_since")), {s: v["not_read"] for s, v in syms.items() if v.get("not_read")},
                {s: v["refused"] for s, v in syms.items() if v.get("refused")}, {s: v["starts_after_a_unit_slip"] for s, v in syms.items() if v.get("starts_after_a_unit_slip")}))
            say("   e.g. %s" % {s: {k: syms[s].get(k) for k in ("days", "first", "newest", "added")} for s in list(syms)[12:18]})
            day = market["day_file"]
            say("the day file: %s" % json.dumps(day))
            check(not [s for s, v in syms.items() if v.get("not_read") or v.get("waiting")], "every symbol was read inside the run's time")
            bm = day.get("beside_massive") or {}
            check(bool(day["built_beside_massive"]) and day["written_in_massives_place"] == [] and bm.get("on_both", 0) >= 25 and bm.get("close_within_1_percent", 0) >= 0.9 * bm.get("on_both", 1),
                  "Massive files the day: a copy is built beside it (%s), nothing in its place; of %d coins on both, the close is within 1%% on %d; FMP's dollars traded are %s times Massive's (median)" % (
                      day["built_beside_massive"], bm.get("on_both", 0), bm.get("close_within_1_percent", 0), bm.get("dollars_traded_over_massives_median")))
            d = bm.get("day")
            if d and d in files:
                theirs = json.loads(gzip.decompress(MS._s3().get_object(Bucket=X.S3_BUCKET, Key=X.MASSIVE_DAYS + "%s/%s.json.gz" % (d[:4], d))["Body"].read()))
                a = {x["T"]: x for x in files[d]["results"]}
                b = {x["T"]: x for x in theirs["results"] if str(x.get("T", "")).endswith("USD")}
                for t in ("X:BTCUSD", "X:ETHUSD", "X:ZECUSD", "X:HYPEUSD"):
                    if t in a and t in b:
                        say("   %s %s: ours %s | Massive o %s h %s l %s c %s v %s t %s" % (t, d, a[t], b[t].get("o"), b[t].get("h"), b[t].get("l"), b[t].get("c"), b[t].get("v"), b[t].get("t")))
                check(all(a[t]["t"] == b[t]["t"] for t in a if t in b), "a row's stamp is Massive's own for that day (its last millisecond) on every coin both hold")
                def radar(rows):
                    liq = sorted(((float(x["c"]) * float(x.get("v") or 0), t[2:-3]) for t, x in rows.items() if t[2:-3] not in STABLES and x.get("c")), reverse=True)
                    return [s for dv, s in liq if dv >= 3.0e6][:150]
                ours_r, theirs_r = radar(a), radar(b)
                say("the radar's own rule on each file: Massive's keeps %d coins, the built one (40 coins asked) %d; of Massive's %d, %d are in ours; Massive's not in ours: %s" % (
                    len(theirs_r), len(ours_r), len(theirs_r), sum(1 for s in theirs_r if s in ours_r), [s for s in theirs_r if s not in ours_r]))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
        else:
            r.ok("both dry runs clean: nothing was written")


if __name__ == "__main__":
    main()
