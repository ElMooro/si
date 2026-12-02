#!/usr/bin/env python3
"""ops 7159 - what the list of listings, a company's details and the daily coin file can be kept fresh from once Massive
is gone, measured against Massive's own copies while they are still fed (read-only).

  1. THE LIST   Nasdaq Trader's symbol directory (free; justhodl-us-eod already keeps it daily) beside the Polygon
                bank's list: the same tickers? does its ETF flag and a name rule give the type Massive gives?
  2. DETAILS    shares outstanding: SEC filings (free; justhodl-xbrl-fundamentals keeps them) and the FMP bank's
                shares-float file, beside Massive's weighted shares outstanding
  3. COIN FILE  a day's whole-market coin file built from the FMP price bank's coin histories, beside Massive's file
                of that day: names, closes, and what "volume" means in each
  4. RATIOS     what the warehouse already holds to work P/E and the other ratios out for free (names and counts only)

READ-ONLY: lists and reads objects; no provider is asked; nothing is invoked or written.  Identifier values (cik, figi,
cusip, isin) are never printed.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import random
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7159_shelf_topup_sources_look"
LIVE = "justhodl-dashboard-live"
PB, FMP = "data/warm/polygon-bank/", "data/warm/fmp/"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
HIDE = ("cik", "figi", "cusip", "isin", "lei", "sedol")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def kind_by_name(name, etf):
    """A listing's type told from the directory alone: its ETF flag, then words in its name."""
    n = " " + re.sub(r"[^a-z0-9 ]", " ", str(name or "").lower()) + " "
    if etf:
        return "ETN" if (" etn " in n or " notes " in n or " note " in n) else "ETF"
    for words, kind in (((" warrant", ), "WARRANT"), ((" unit ", " units "), "UNIT"), ((" right ", " rights "), "RIGHT"),
                        ((" american depositary", " american depository", " ads ", " adr "), "ADRC"),
                        ((" preferred", " depositary shares", " depositary share", " pfd "), "PFD"),
                        ((" notes due", " notes ", " debentures", " bond "), "SP"),
                        ((" trust ", " fund "), "FUND")):
        if any(w in n for w in words):
            return kind
    return "CS"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def raw(key):
        body = s3.get_object(Bucket=LIVE, Key=key)
        data = body["Body"].read()
        return (gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data), body["LastModified"]

    def read(key):
        data, when = raw(key)
        return json.loads(data), when

    def rows_of(doc):
        if isinstance(doc, list):
            return doc
        for name in ("results", "data", "rows"):
            if isinstance(doc, dict) and isinstance(doc.get(name), list):
                return doc[name]
        return []

    def keys(prefix, cap=60000):
        out, token = [], None
        while len(out) < cap:
            kw = {"Bucket": LIVE, "Prefix": prefix, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out.extend(page.get("Contents", []))
            token = page.get("NextContinuationToken")
            if not token:
                break
        return out

    def folders(prefix):
        out, token = [], None
        while True:
            kw = {"Bucket": LIVE, "Prefix": prefix, "Delimiter": "/", "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            out.extend(p["Prefix"][len(prefix):].rstrip("/") for p in page.get("CommonPrefixes", []))
            token = page.get("NextContinuationToken")
            if not token:
                return out

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        now = datetime.now(timezone.utc)
        r.heading("7159 - sources to keep the list, the details and the coin file fresh without Massive (read-only), %s" % now.isoformat(timespec="minutes"))
        listed_doc, listed_when = read(PB + "tickers-stocks-active/latest.json.gz")
        listed = {x["ticker"]: x for x in rows_of(listed_doc) if x.get("ticker")}

        r.section("1. the list: Nasdaq Trader's directory beside Massive's list")
        try:
            text, when = raw("data/warm/us-eod/universe/latest.txt.gz")
            lines = [x for x in text.decode("utf-8", "replace").splitlines() if x.strip()]
            head = [h.strip() for h in lines[0].split("|")]
            ix = {h: i for i, h in enumerate(head)}
            say("the directory as kept: written %s, %d lines, columns %s" % (when.isoformat(timespec="minutes"), len(lines), head))
            ours = {}
            for line in lines[1:]:
                c = line.split("|")
                if len(c) < len(head) or line.startswith("File Creation Time") or c[ix["Test Issue"]].strip().upper() == "Y":
                    continue
                t = (c[ix["CQS Symbol"]].strip() if "CQS Symbol" in ix else "") or c[ix["Symbol"]].strip()
                if t and " " not in t:
                    ours[t] = {"name": c[ix["Security Name"]].strip(), "etf": c[ix["ETF"]].strip().upper() == "Y", "exchange": c[ix["Listing Exchange"]].strip(),
                               "traded": c[ix["Nasdaq Traded"]].strip() if "Nasdaq Traded" in ix else "", "status": c[ix["Financial Status"]].strip() if "Financial Status" in ix else ""}
            a, b = set(ours), set(listed)
            say("tickers: the directory %d, Massive's list %d (written %s); on both %d; only the directory %d %s; only Massive %d %s" % (
                len(a), len(b), listed_when.isoformat(timespec="minutes"), len(a & b), len(a - b), sorted(a - b)[:12], len(b - a), sorted(b - a)[:12]))
            say("   only Massive, by its type: %s" % dict(Counter(str(listed[t].get("type")) for t in b - a).most_common(10)))
            say("   only the directory, as the name rule would type them: %s" % dict(Counter(kind_by_name(ours[t]["name"], ours[t]["etf"]) for t in a - b).most_common(10)))
            both = sorted(a & b)
            agree, table = 0, Counter()
            for t in both:
                mine, theirs = kind_by_name(ours[t]["name"], ours[t]["etf"]), str(listed[t].get("type"))
                agree += mine == theirs
                table[(theirs, mine)] += 1
            say("the type told from the directory (ETF flag + words in the name) is Massive's type on %d of %d (%.1f%%)" % (agree, len(both), 100.0 * agree / max(1, len(both))))
            for theirs in sorted({k[0] for k in table}, key=lambda k: -sum(v for (x, _), v in table.items() if x == k)):
                row = {m: v for (x, m), v in table.items() if x == theirs}
                say("   Massive %-8s %5d -> told as %s" % (theirs, sum(row.values()), dict(sorted(row.items(), key=lambda kv: -kv[1])[:5])))
            etf_a, etf_b = {t for t in both if ours[t]["etf"]}, {t for t in both if listed[t].get("type") in ("ETF", "ETN", "ETV", "ETS")}
            say("the ETF flag: the directory flags %d, Massive types %d as exchange-traded products; flagged and typed so %d; flagged only %s; typed only %s" % (
                len(etf_a), len(etf_b), len(etf_a & etf_b), sorted(etf_a - etf_b)[:8], sorted(etf_b - etf_a)[:8]))
            ex = Counter((ours[t]["exchange"], str(listed[t].get("primary_exchange"))) for t in both)
            say("listing exchange letter -> Massive's primary_exchange: %s" % dict(ex.most_common(12)))
            wrong_cs = [t for t in both if kind_by_name(ours[t]["name"], ours[t]["etf"]) == "CS" and listed[t].get("type") != "CS"][:14]
            say("   told as common stock where Massive says otherwise, e.g. %s" % [(t, listed[t].get("type"), ours[t]["name"][:44]) for t in wrong_cs])
        except Exception as e:                               # noqa: BLE001
            say("the directory: %s %s" % (type(e).__name__, clean(e)[:200]))

        r.section("2. details: shares outstanding beside Massive's")
        random.seed(7)
        common = [t for t, x in listed.items() if x.get("type") == "CS"]
        sample = ["AAPL", "MSFT", "NVDA", "GOOGL", "BRK.B", "JPM", "XOM", "KO", "TSLA", "PLTR", "META", "V"] + random.sample(common, 60)
        fmp_shares = {}
        try:
            fs = [f for f in folders(FMP) if "float" in f or "shares" in f]
            for f in fs:
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=FMP + f + "/", MaxKeys=4).get("Contents", [])
                say("FMP bank %s: %s" % (f, [(o["Key"][len(FMP + f) + 1:], o["Size"], o["LastModified"].strftime("%m-%d %H:%M")) for o in first]))
                for o in first:
                    if o["Size"] < 60000000 and ("all" in f or "bulk" in f or len(first) == 1):
                        doc, _ = read(o["Key"])
                        rows = rows_of(doc) or (doc if isinstance(doc, list) else [])
                        if rows and isinstance(rows[0], dict):
                            say("   %s: %d rows; fields %s" % (o["Key"][len(FMP):], len(rows), sorted(rows[0])[:14]))
                            for x in rows:
                                s = str(x.get("symbol") or "").replace("-", ".")
                                v = x.get("outstandingShares") or x.get("sharesOutstanding")
                                if s and v:
                                    fmp_shares[s] = (float(v), x.get("date"))
                        break
        except Exception as e:                               # noqa: BLE001
            say("FMP shares: %s %s" % (type(e).__name__, clean(e)[:160]))
        say("FMP's file gives a share count for %d symbols; %d of Massive's %d common stocks are in it" % (len(fmp_shares), sum(1 for t in common if t in fmp_shares), len(common)))

        def one(t):
            out = {"t": t}
            try:
                d, when = read(PB + "ticker-details/%s.json.gz" % t)
                res = d.get("results") or {}
                out.update(massive=res.get("weighted_shares_outstanding"), massive_class=res.get("share_class_shares_outstanding"), details_age=(now - when).days)
            except Exception:                                # noqa: BLE001
                pass
            try:
                x, when = read("data/xbrl-fundamentals/%s.json" % t.replace(".", "-"))
                obs = (x.get("concepts") or {}).get("shares_outstanding") or []
                out["sec_age"] = (now - when).days
                out["sec_keys"] = sorted(obs[-1])[:12] if obs and isinstance(obs[-1], dict) else None
                if obs and isinstance(obs[-1], dict):
                    newest = max(obs, key=lambda o: (str(o.get("filed") or ""), str(o.get("end") or "")))
                    out.update(sec=newest.get("val") or newest.get("value"), sec_end=newest.get("end"), sec_filed=newest.get("filed"))
                out["sec_concepts"] = len(x.get("concepts") or {})
            except Exception as e:                           # noqa: BLE001
                out["sec_err"] = type(e).__name__
            return out
        with ThreadPoolExecutor(12) as pool:
            got = list(pool.map(one, sample))
        say("a SEC observation's fields: %s" % next((g["sec_keys"] for g in got if g.get("sec_keys")), None))
        have_sec = [g for g in got if g.get("sec") and g.get("massive")]
        have_fmp = [g for g in got if g.get("massive") and g["t"] in fmp_shares]
        def spread(pairs):
            d = sorted(abs(a / b - 1) * 100 for a, b in pairs if a and b)
            return ("n %d, median %.2f%% apart, nine in ten within %.1f%%, worst %.0f%%" % (len(d), d[len(d) // 2], d[int(len(d) * 0.9)], d[-1])) if d else "none"
        say("of %d sampled common stocks: SEC share count for %d (file missing for %d), FMP for %d" % (len(got), len(have_sec), sum(1 for g in got if g.get("sec_err")), len(have_fmp)))
        say("SEC's newest cover-page share count against Massive's weighted shares outstanding: %s" % spread([(float(g["sec"]), float(g["massive"])) for g in have_sec]))
        say("FMP's outstanding shares against Massive's weighted shares outstanding: %s" % spread([(fmp_shares[g["t"]][0], float(g["massive"])) for g in have_fmp]))
        for g in got[:12]:
            say("   %s: Massive %s (class %s) | SEC %s as of %s filed %s | FMP %s" % (g["t"], g.get("massive"), g.get("massive_class"), g.get("sec"), g.get("sec_end"), g.get("sec_filed"), fmp_shares.get(g["t"])))
        ages = sorted(g["sec_age"] for g in got if g.get("sec_age") is not None)
        say("the SEC fundamentals files of the sample: %d there, age in days median %s, oldest %s" % (len(ages), ages[len(ages) // 2] if ages else None, ages[-1] if ages else None))

        r.section("3. the coin file: built from the FMP price bank, beside Massive's file of that day")
        try:
            ks = keys(FMP + "historical-price-eod-full/")
            coins = sorted(k["Key"] for k in ks if re.search(r"/[A-Z0-9]{2,12}USD\.json\.gz$", k["Key"]))
            fresh = sum(1 for k in ks if re.search(r"/[A-Z0-9]{2,12}USD\.json\.gz$", k["Key"]) and (now - k["LastModified"]).days <= 2)
            say("the FMP price bank keeps %d histories named <coin>USD, %d written in the last two days" % (len(coins), fresh))

            def series(key):
                try:
                    d, _ = read(key)
                    rows = d if isinstance(d, list) else rows_of(d) or d.get("historical") or []
                    return key.rsplit("/", 1)[1][:-8], {str(x.get("date"))[:10]: x for x in rows[:12] if isinstance(x, dict)}
                except Exception:                            # noqa: BLE001
                    return key.rsplit("/", 1)[1][:-8], {}
            with ThreadPoolExecutor(16) as pool:
                hist = dict(pool.map(series, coins))
            for back in (1, 2):
                day = (now - timedelta(days=back)).date().isoformat()
                theirs_doc, _ = read(PB + "grouped-crypto/%s/%s.json.gz" % (day[:4], day))
                theirs = {str(x.get("T"))[2:]: x for x in theirs_doc.get("results") or [] if str(x.get("T", "")).startswith("X:") and str(x.get("T")).endswith("USD")}
                ours = {s: h[day] for s, h in hist.items() if day in h and h[day].get("close")}
                both = sorted(set(ours) & set(theirs))
                near = sum(1 for s in both if theirs[s].get("c") and abs(float(ours[s]["close"]) / float(theirs[s]["c"]) - 1) < 0.01)
                unit = sorted(float(ours[s]["volume"]) / float(theirs[s]["v"]) for s in both if ours[s].get("volume") and theirs[s].get("v"))
                money = sorted(float(ours[s]["volume"]) / (float(theirs[s]["v"]) * float(theirs[s]["c"])) for s in both if ours[s].get("volume") and theirs[s].get("v") and theirs[s].get("c"))
                say("%s: Massive's file %d coins against the dollar, FMP's histories %d with that day; on both %d; close within 1%% on %d" % (day, len(theirs), len(ours), len(both), near))
                if unit:
                    say("   FMP 'volume' / Massive 'v' (coins): median %.3g, quartiles %.3g .. %.3g | FMP 'volume' / (Massive v x close) (dollars): median %.3g, quartiles %.3g .. %.3g" % (
                        unit[len(unit) // 2], unit[len(unit) // 4], unit[3 * len(unit) // 4], money[len(money) // 2], money[len(money) // 4], money[3 * len(money) // 4]))
                top_theirs = [s for s in sorted(theirs, key=lambda s: -(float(theirs[s].get("c") or 0) * float(theirs[s].get("v") or 0)))][:40]
                say("   Massive's 40 largest by money traded: %d are in FMP's histories; missing %s" % (sum(1 for s in top_theirs if s in ours), [s for s in top_theirs if s not in ours][:12]))
                for s in ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD"):
                    if s in ours and s in theirs:
                        say("   %s: FMP %s | Massive o %s h %s l %s c %s v %s t %s" % (s, {k: ours[s].get(k) for k in ("open", "high", "low", "close", "volume")}, theirs[s].get("o"), theirs[s].get("h"),
                                                                                    theirs[s].get("l"), theirs[s].get("c"), theirs[s].get("v"), datetime.fromtimestamp(theirs[s]["t"] / 1000, timezone.utc).isoformat(timespec="minutes")))
        except Exception as e:                               # noqa: BLE001
            say("the coin file: %s %s" % (type(e).__name__, clean(e)[:200]))

        r.section("4. ratios: what is already here to work them out for free")
        try:
            idx, when = read("data/xbrl-fundamentals-index.json")
            say("the SEC fundamentals index (written %s): keys %s" % (when.isoformat(timespec="minutes"), sorted(idx)[:16]))
            say("   %s" % json.dumps({k: v for k, v in idx.items() if not isinstance(v, (list, dict))})[:600])
            for k, v in idx.items():
                if isinstance(v, dict) and len(v) < 60:
                    say("   %s: %s" % (k, json.dumps(v)[:500]))
                elif isinstance(v, (list, dict)):
                    say("   %s: %d entries" % (k, len(v)))
        except Exception as e:                               # noqa: BLE001
            say("the SEC fundamentals index: %s" % type(e).__name__)
        try:
            n = len(keys("data/xbrl-fundamentals/", 30000))
            x, when = read("data/xbrl-fundamentals/AAPL.json")
            eps = (x.get("concepts") or {}).get("eps_diluted") or []
            say("SEC fundamentals files: %d; AAPL written %s, %s observations in %s concepts; its last three diluted-EPS observations: %s" % (
                n, when.isoformat(timespec="minutes"), x.get("n_observations"), x.get("n_concepts_covered"), json.dumps([{k: v for k, v in o.items() if k not in HIDE} for o in eps[-3:]])[:700]))
        except Exception as e:                               # noqa: BLE001
            say("SEC fundamentals files: %s" % type(e).__name__)
        try:
            fs = [f for f in folders(FMP) if any(w in f for w in ("ratio", "metric", "profile", "stock-list", "etf-list", "trading-list", "screener"))]
            for f in fs:
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=FMP + f + "/", MaxKeys=3).get("Contents", [])
                say("FMP bank %s: %s" % (f, [(o["Key"][len(FMP + f) + 1:], o["Size"], o["LastModified"].strftime("%m-%d %H:%M")) for o in first]))
        except Exception as e:                               # noqa: BLE001
            say("FMP ratio folders: %s" % type(e).__name__)
        r.ok("read")


if __name__ == "__main__":
    main()
