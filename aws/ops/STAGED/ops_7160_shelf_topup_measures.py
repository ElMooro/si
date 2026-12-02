#!/usr/bin/env python3
"""ops 7160 - the measures the shelf's three top-ups are built on (read-only; ONE light FMP request).

After ops 7159 (the directory equals Massive's list on 13,266 of 13,271 tickers; the FMP price bank does not keep the
large coins), what is still not known:

  1. SHARES     Massive's weighted shares outstanding beside SEC's cover-page count and FMP's file, on every common
                stock and depositary receipt Massive lists (not a sample), one share class and several apart
  2. FUNDS      a fund's shares outstanding: the funds' ledger (net assets / NAV) beside Massive's figure
  3. DETAILS    the field names a details document carries, by type (names only; identifier values never printed)
  4. TYPES      a sharper name rule for a new listing, scored on the whole directory
  5. COINS      FMP's whole coin market in one request beside Massive's file: names, what "volume" is, and how many of
                the coins the one reader (crypto 200-day radar) keeps are there

READ-ONLY: objects are listed and read; one FMP request (the whole coin market's quotes); nothing is invoked or written.
The FMP key is read from the parameter store and never logged; a URL carrying it is never logged.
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
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7160_shelf_topup_measures"
LIVE = "justhodl-dashboard-live"
PB, FMP = "data/warm/polygon-bank/", "data/warm/fmp/"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
HIDE = ("cik", "figi", "cusip", "isin", "lei", "sedol")
STABLES = {"USDT", "USDC", "DAI", "BUSD", "TUSD", "USDP", "FDUSD", "PYUSD", "GUSD", "USDD", "FRAX", "LUSD", "EURT", "EURS", "USTC", "USDE", "CRVUSD", "USDL"}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def kind_by_name(name, etf):
    """A new listing's type told from the directory alone (the sharper rule): the ETF flag, then words in its name."""
    n = " " + re.sub(r"[^a-z0-9 ]", " ", str(name or "").lower()) + " "
    n = re.sub(r"\s+", " ", n)
    if etf:
        return "ETN" if (" etn " in n or " etns " in n or " exchange traded note" in n) else "ETF"
    has = lambda *words: any(w in n for w in words)                                    # noqa: E731
    if has(" warrant"):
        return "WARRANT"
    if has(" unit ", " units "):
        return "UNIT"
    if has(" right ", " rights "):
        return "RIGHT"
    if has(" american depositary", " american depository", " ads ", " adr ", " adrs ", " new york registry"):
        return "ADRC"
    if has(" preferred", " depositary share", " pfd ", " cumulative ", " perpetual "):
        return "PFD"
    if has(" notes due", " senior notes", " subordinated notes", " debentures", " notes ", " note ", " bond ", " bonds "):
        return "SP"
    if has(" common stock", " common share", " ordinary share", " class a ", " class b ", " class c "):
        return "CS"
    if has(" fund ", " income trust ", " municipal ", " closed end ", " shares of beneficial interest"):
        return "FUND"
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

    def keys(prefix, cap=80000):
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

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def buckets(pairs):
            d = sorted(abs(a / b - 1) * 100 for a, b in pairs if a and b)
            if not d:
                return "none"
            within = lambda x: 100.0 * sum(1 for v in d if v <= x) / len(d)             # noqa: E731
            return "n %d: within 1%% %.0f%%, 2%% %.0f%%, 5%% %.0f%%, 10%% %.0f%%, 25%% %.0f%%; median %.2f%%" % (len(d), within(1), within(2), within(5), within(10), within(25), d[len(d) // 2])

        now = datetime.now(timezone.utc)
        r.heading("7160 - the measures the shelf's top-ups are built on (read-only), %s" % now.isoformat(timespec="minutes"))
        listed_doc, _ = read(PB + "tickers-stocks-active/latest.json.gz")
        listed = {x["ticker"]: x for x in rows_of(listed_doc) if x.get("ticker")}

        # every details document Massive's bank keeps for a listed ticker
        def details(t):
            try:
                d, when = read(PB + "ticker-details/%s.json.gz" % t)
                return t, (d.get("results") or {}), when
            except Exception:                                # noqa: BLE001
                return t, None, None
        with ThreadPoolExecutor(32) as pool:
            det = {t: (res, when) for t, res, when in pool.map(details, sorted(listed)) if res}

        r.section("3. details: the field names a document carries, by type")
        say("details documents read for %d of %d listed tickers" % (len(det), len(listed)))
        by_type = {}
        for t, (res, _) in det.items():
            c = by_type.setdefault(str(listed[t].get("type")), Counter())
            c.update(k for k, v in res.items() if v not in (None, "", [], {}))
            c["_n"] += 1
        for kind in ("CS", "ADRC", "ETF", "PFD", "FUND", "WARRANT", "UNIT"):
            c = by_type.get(kind) or Counter()
            n = c.pop("_n", 0)
            say("   %-8s %5d documents; fields (share of documents): %s" % (kind, n, {k: "%.0f%%" % (100.0 * v / max(1, n)) for k, v in sorted(c.items(), key=lambda kv: -kv[1])}))
        ages = sorted((now - when).days for _, when in det.values())
        say("their age in days: median %d, nine in ten within %d, oldest %d" % (ages[len(ages) // 2], ages[int(len(ages) * 0.9)], ages[-1]))

        r.section("1. shares outstanding: Massive beside SEC and FMP, every common stock and depositary receipt")
        fmp_shares, fmp_day = {}, None
        try:
            ff = sorted((k["Key"], k["Size"], k["LastModified"]) for k in keys(FMP + "shares-float-all/") if "/p" not in k["Key"][len(FMP) + 17:])
            say("the FMP bank's shares-float files: %d; names %s .. %s; the newest written %s" % (len(ff), [f[0][len(FMP) + 17:] for f in ff[:2]], [f[0][len(FMP) + 17:] for f in ff[-3:]], max(f[2] for f in ff).isoformat(timespec="minutes")))
            newest = max(ff, key=lambda f: f[2])
            doc, fmp_day = read(newest[0])
            for x in rows_of(doc) or (doc if isinstance(doc, list) else []):
                s, v = str(x.get("symbol") or "").replace("-", "."), x.get("outstandingShares")
                if s and v:
                    fmp_shares[s] = (float(v), str(x.get("date"))[:10])
            dates = Counter(v[1][:7] for v in fmp_shares.values())
            say("   read %s: %d symbols with a count; the months their own dates fall in: %s" % (newest[0][len(FMP):], len(fmp_shares), dict(sorted(dates.items())[-6:])))
        except Exception as e:                               # noqa: BLE001
            say("FMP shares: %s %s" % (type(e).__name__, clean(e)[:160]))
        xk = {k["Key"][len("data/xbrl-fundamentals/"):-5]: k for k in keys("data/xbrl-fundamentals/") if k["Key"].endswith(".json")}
        size = sum(k["Size"] for k in xk.values())
        fresh = Counter(min(9, (now - k["LastModified"]).days // 7) for k in xk.values())
        say("SEC fundamentals files: %d, %.0f MB in all (median %.0f KB); written this many weeks ago: %s" % (len(xk), size / 1e6, sorted(k["Size"] for k in xk.values())[len(xk) // 2] / 1e3, dict(sorted(fresh.items()))))
        stock = [t for t in det if listed[t].get("type") in ("CS", "ADRC") and det[t][0].get("weighted_shares_outstanding")]
        say("common stocks and depositary receipts with a Massive weighted share count: %d (CS %d, ADRC %d); a SEC file exists for %d; FMP has a count for %d" % (
            len(stock), sum(1 for t in stock if listed[t]["type"] == "CS"), sum(1 for t in stock if listed[t]["type"] == "ADRC"),
            sum(1 for t in stock if t.replace(".", "-") in xk), sum(1 for t in stock if t in fmp_shares)))
        random.seed(11)
        pick = random.sample([t for t in stock if t.replace(".", "-") in xk], min(900, len([t for t in stock if t.replace(".", "-") in xk])))

        def sec(t):
            try:
                x, _ = read("data/xbrl-fundamentals/%s.json" % t.replace(".", "-"))
                obs = [o for o in (x.get("concepts") or {}).get("shares_outstanding") or [] if isinstance(o, dict) and o.get("val")]
                if not obs:
                    return t, None
                newest = max(obs, key=lambda o: (str(o.get("filed") or ""), str(o.get("end") or "")))
                return t, (float(newest["val"]), str(newest.get("end")), str(newest.get("filed")), str(newest.get("concept_used")), str(newest.get("form")))
            except Exception:                                # noqa: BLE001
                return t, None
        with ThreadPoolExecutor(16) as pool:
            secs = dict(pool.map(sec, pick))
        one = lambda t: not det[t][0].get("share_class_shares_outstanding") or abs(det[t][0]["share_class_shares_outstanding"] / det[t][0]["weighted_shares_outstanding"] - 1) < 0.01   # noqa: E731
        w = lambda t: float(det[t][0]["weighted_shares_outstanding"])                 # noqa: E731
        say("SEC files read for %d sampled; a share count in %d; the concept it comes from: %s; the form: %s" % (
            len(pick), sum(1 for v in secs.values() if v), dict(Counter(v[3] for v in secs.values() if v).most_common(4)), dict(Counter(v[4] for v in secs.values() if v).most_common(5))))
        recent = lambda t: secs[t] and secs[t][2] >= (now - timedelta(days=150)).date().isoformat()   # noqa: E731
        for label, group in (("one share class", [t for t in pick if one(t)]), ("several classes", [t for t in pick if not one(t)])):
            say("%s (%d sampled):" % (label, len(group)))
            say("   SEC, filed in the last 150 days, against Massive: %s" % buckets([(secs[t][0], w(t)) for t in group if recent(t)]))
            say("   SEC, any age, against Massive:                   %s" % buckets([(secs[t][0], w(t)) for t in group if secs[t]]))
            say("   FMP against Massive:                             %s" % buckets([(fmp_shares[t][0], w(t)) for t in group if t in fmp_shares]))
            say("   FMP against Massive's count of the one class:    %s" % buckets([(fmp_shares[t][0], float(det[t][0]["share_class_shares_outstanding"])) for t in group if t in fmp_shares and det[t][0].get("share_class_shares_outstanding")]))
        far = sorted(((abs(secs[t][0] / w(t) - 1), t) for t in pick if recent(t) and one(t)), reverse=True)[:10]
        say("one class, SEC recent, the furthest from Massive: %s" % [(t, "%.0f%%" % (100 * d), "%.4g" % secs[t][0], "%.4g" % w(t), secs[t][1], secs[t][3][:28]) for d, t in far])
        both = [t for t in pick if recent(t) and t in fmp_shares]
        agree = [t for t in both if abs(secs[t][0] / fmp_shares[t][0] - 1) < 0.02]
        say("where SEC (recent) and FMP agree with each other within 2%% (%d of %d): against Massive %s" % (len(agree), len(both), buckets([(secs[t][0], w(t)) for t in agree])))

        r.section("2. funds: the funds' ledger beside Massive's shares outstanding")
        try:
            led, when = read("data/warm/etf-assets/ledger.json.gz")
            funds = led.get("funds") or {}
            newest = Counter(str((f.get("rows") or [[None]])[0][0]) for f in funds.values())
            say("the ledger (written %s): %d funds; the newest day of each: %s" % (when.isoformat(timespec="minutes"), len(funds), dict(sorted(newest.items())[-5:])))
            etps = [t for t in det if listed[t].get("type") in ("ETF", "ETN", "ETV", "ETS")]
            has = [t for t in etps if det[t][0].get("share_class_shares_outstanding")]
            say("Massive lists %d exchange-traded products with a details document; a share count on %d; in the ledger %d" % (len(etps), len(has), sum(1 for t in has if t in funds and funds[t].get("rows"))))
            say("   ledger shares against Massive's: %s" % buckets([(float(funds[t]["rows"][0][2]), float(det[t][0]["share_class_shares_outstanding"])) for t in has if t in funds and funds[t].get("rows") and funds[t]["rows"][0][2]]))
            say("   e.g. %s" % [(t, funds[t]["rows"][0][0], funds[t]["rows"][0][2], det[t][0]["share_class_shares_outstanding"], (now - det[t][1]).days) for t in ("SPY", "QQQ", "IWM", "TLT", "GLD", "ARKK") if t in funds and t in det])
        except Exception as e:                               # noqa: BLE001
            say("the funds' ledger: %s %s" % (type(e).__name__, clean(e)[:160]))

        r.section("4. types: the sharper name rule on the whole directory")
        try:
            text, _ = raw("data/warm/us-eod/universe/latest.txt.gz")
            lines = [x for x in text.decode("utf-8", "replace").splitlines() if x.strip()]
            ix = {h.strip(): i for i, h in enumerate(lines[0].split("|"))}
            table, agree, n = Counter(), 0, 0
            for line in lines[1:]:
                c = line.split("|")
                if len(c) < len(ix) or c[ix["Test Issue"]].strip().upper() == "Y":
                    continue
                t = c[ix["CQS Symbol"]].strip() or c[ix["Symbol"]].strip()
                if t in listed:
                    mine, theirs = kind_by_name(c[ix["Security Name"]], c[ix["ETF"]].strip().upper() == "Y"), str(listed[t].get("type"))
                    n += 1
                    agree += mine == theirs
                    table[(theirs, mine)] += 1
            say("the sharper rule gives Massive's type on %d of %d (%.1f%%)" % (agree, n, 100.0 * agree / max(1, n)))
            cs_told = sum(v for (a, b), v in table.items() if b == "CS")
            say("   told as common stock: %d, of which Massive says common stock %d (%.1f%%); Massive's common stocks told so: %.1f%%" % (
                cs_told, table[("CS", "CS")], 100.0 * table[("CS", "CS")] / max(1, cs_told), 100.0 * table[("CS", "CS")] / max(1, sum(v for (a, b), v in table.items() if a == "CS"))))
            for theirs in ("CS", "ADRC", "PFD", "FUND", "SP", "UNIT", "ETN"):
                say("   Massive %-8s -> %s" % (theirs, dict(sorted(((b, v) for (a, b), v in table.items() if a == theirs), key=lambda kv: -kv[1])[:6])))
        except Exception as e:                               # noqa: BLE001
            say("the directory: %s %s" % (type(e).__name__, clean(e)[:200]))

        r.section("5. coins: FMP's whole coin market in one request beside Massive's file")
        try:
            day = (now - timedelta(days=1)).date().isoformat()
            theirs_doc, _ = read(PB + "grouped-crypto/%s/%s.json.gz" % (day[:4], day))
            theirs = {str(x.get("T"))[2:]: x for x in theirs_doc.get("results") or [] if str(x.get("T", "")).startswith("X:") and str(x.get("T")).endswith("USD")}
            kept = sorted(((float(x["c"]) * float(x.get("v") or 0), s) for s, x in theirs.items() if s[:-3] not in STABLES and x.get("c")), reverse=True)
            radar = [s for d, s in kept if d >= 3.0e6][:150]
            say("Massive's file of %s: %d coins against the dollar; the radar's own rule (not a stable coin, $3M traded, the 150 largest) keeps %d: %s .." % (day, len(theirs), len(radar), radar[:14]))
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
            got = None
            for form in ("short=false&", ""):
                try:
                    req = urllib.request.Request("https://financialmodelingprep.com/stable/batch-crypto-quotes?%sapikey=%s" % (form, key), headers={"User-Agent": "justhodl-ops/1.0", "Accept": "application/json"})
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        body = resp.read()
                    got = json.loads(body)
                    say("FMP batch-crypto-quotes (%s): HTTP 200, %d bytes, %d rows; fields %s" % (form or "plain", len(body), len(got), sorted(got[0]) if got and isinstance(got[0], dict) else None))
                    break
                except Exception as e:                       # noqa: BLE001
                    say("FMP batch-crypto-quotes (%s): %s %s" % (form or "plain", type(e).__name__, clean(e)[:120]))
            del key
            quotes = {str(x.get("symbol")): x for x in got or [] if isinstance(x, dict) and str(x.get("symbol", "")).endswith("USD")}
            say("   quoted against the dollar: %d; of Massive's %d: %d; of the radar's %d: %d; the radar's names FMP does not quote: %s" % (
                len(quotes), len(theirs), sum(1 for s in theirs if s in quotes), len(radar), sum(1 for s in radar if s in quotes), [s for s in radar if s not in quotes][:20]))
            for s in ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "LTCUSD", "HYPEUSD"):
                if s in quotes and s in theirs:
                    q, m = quotes[s], theirs[s]
                    say("   %s: FMP %s | Massive yesterday c %s v %s (v x c = %.4g)" % (s, {k: q.get(k) for k in sorted(q) if k != "symbol"}, m.get("c"), m.get("v"), float(m["c"]) * float(m.get("v") or 0)))
            price = [(float(quotes[s]["price"]), float(theirs[s]["c"])) for s in radar if s in quotes and quotes[s].get("price")]
            say("   the radar's coins, FMP's price now against Massive's close of yesterday: %s" % buckets(price))
            vol = sorted(float(quotes[s]["volume"]) / (float(theirs[s]["v"]) * float(theirs[s]["c"])) for s in radar if s in quotes and quotes[s].get("volume") and theirs[s].get("v"))
            volc = sorted(float(quotes[s]["volume"]) / float(theirs[s]["v"]) for s in radar if s in quotes and quotes[s].get("volume") and theirs[s].get("v"))
            if vol:
                say("   FMP 'volume' over Massive's dollars traded: quartiles %.3g / %.3g / %.3g; over Massive's coins traded: %.3g / %.3g / %.3g" % (
                    vol[len(vol) // 4], vol[len(vol) // 2], vol[3 * len(vol) // 4], volc[len(volc) // 4], volc[len(volc) // 2], volc[3 * len(volc) // 4]))
            ours = sorted(((float(q.get("volume") or 0), s) for s, q in quotes.items() if s[:-3] not in STABLES and q.get("price")), reverse=True)
            for label, rank in (("ranked by FMP 'volume' as dollars", [s for _, s in ours][:150]),
                                ("ranked by FMP 'volume' x price", [s for _, s in sorted(((float(q.get("volume") or 0) * float(q.get("price") or 0), s) for s, q in quotes.items() if s[:-3] not in STABLES), reverse=True)][:150])):
                say("   FMP's 150 largest %s: %d of the radar's %d are among them; its first 14: %s" % (label, sum(1 for s in radar if s in rank), len(radar), rank[:14]))
            # the daily history's own volume, where the warehouse already keeps one
            for s, root in (("BTCUSD", "data/warm/exchange-bars/"), ("ETHUSD", "data/warm/exchange-bars/"), ("DOGEUSD", "data/warm/exchange-bars/")):
                try:
                    h, _ = read(root + s + ".json.gz")
                    row = next((x for x in h if str(x.get("date"))[:10] == day), None)
                    say("   %s daily history row of %s: %s | Massive o %s h %s l %s c %s v %s" % (s, day, row, theirs[s].get("o"), theirs[s].get("h"), theirs[s].get("l"), theirs[s].get("c"), theirs[s].get("v")))
                except Exception as e:                       # noqa: BLE001
                    say("   %s history: %s" % (s, type(e).__name__))
        except Exception as e:                               # noqa: BLE001
            say("coins: %s %s" % (type(e).__name__, clean(e)[:200]))
        r.ok("read")


if __name__ == "__main__":
    main()
