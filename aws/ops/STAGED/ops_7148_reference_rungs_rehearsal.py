#!/usr/bin/env python3
"""ops 7148 - REHEARSAL of the stand-in's reference rungs (aws/shared/massive_standin.py as it is in the repo), on the
runner, against the live bucket and against Massive's own answers while Massive still answers.

READ-ONLY.  No function is invoked, nothing is written, no switch is set.  Massive is asked a few dozen small questions
with the key from SSM (sent as a header, never in a URL that is logged); the stand-in reads the bucket only.

  1. the list of tickers (common stocks, then everything) paged the way two engines page it
  2. details: shares and market cap for a dozen names
  3. related companies
  4. the whole-market coin and currency files of the last two days
  5. dividends and splits: not answered until the shelf holds a ticker's whole history (says so)
  6. the engines' own loops with Massive switched off for this process only (env), through the installed door
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7148_reference_rungs_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
NAMES = ["AAPL", "MSFT", "NVDA", "BRK.B", "SPY", "QQQ", "KO", "XOM", "JPM", "TSLA", "PLTR", "IWM"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    import polygon_bankfirst as PB
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7148 - the stand-in's reference rungs: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        true_open = urllib.request.OpenerDirector.open
        last = {"at": 0.0}

        def massive(url, tries=2):
            for n in range(tries):
                wait = 0.5 - (time.time() - last["at"])
                if wait > 0:
                    time.sleep(wait)
                last["at"] = time.time()
                req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with true_open(urllib.request.build_opener(), req, None, 30) as resp:
                        return json.loads(resp.read()), None
                except urllib.error.HTTPError as e:
                    if e.code == 429 and n + 1 < tries:
                        time.sleep(15)
                        continue
                    return None, "HTTP %s" % e.code
                except Exception as e:                       # noqa: BLE001
                    return None, type(e).__name__
            return None, "HTTP 429"

        def ours(url):
            t0 = time.time()
            raw = MS.stand_in(url)
            return (json.loads(raw) if raw else None), (time.time() - t0) * 1000

        def paged(first, ask, pages=40):
            """Every row of a paged list, the way an engine walks next_url."""
            rows, url, n = [], first, 0
            while url and n < pages:
                doc = ask(url)
                if not isinstance(doc, dict):
                    return rows, n, "no answer on page %d" % (n + 1)
                rows.extend(doc.get("results") or [])
                url = doc.get("next_url")
                n += 1
            return rows, n, None

        r.section("1. the list of tickers")
        for label, query in (("common stocks", "type=CS&market=stocks&active=true&limit=1000"), ("every US listing", "market=stocks&active=true&limit=1000")):
            first = "https://api.polygon.io/v3/reference/tickers?" + query
            t0 = time.time()
            mine, pages, err = paged(first, lambda u: ours(u)[0])
            took = time.time() - t0
            theirs, tpages, terr = paged(first, lambda u: massive(u)[0])
            a, b = {x.get("ticker") for x in mine}, {x.get("ticker") for x in theirs}
            say("%s: stand-in %d rows in %d pages (%.1f s)%s; Massive %d rows in %d pages%s; only ours %d %s; only Massive's %d %s" % (
                label, len(mine), pages, took, " [%s]" % err if err else "", len(theirs), tpages, " [%s]" % terr if terr else "",
                len(a - b), sorted(a - b)[:8], len(b - a), sorted(b - a)[:8]))
            if theirs and not terr:
                check(len(mine) == len(a) and len(a ^ b) <= max(25, len(b) // 100), "%s: the stand-in's list is Massive's within 1%% (%d names apart of %d), no name twice" % (label, len(a ^ b), len(b)))
                kinds = {x.get("ticker"): x.get("type") for x in theirs}
                wrong = [x.get("ticker") for x in mine if x.get("ticker") in kinds and kinds[x["ticker"]] != x.get("type")]
                check(len(wrong) <= 5, "%s: a name's type is the one Massive gives (%d differ %s)" % (label, len(wrong), wrong[:6]))
            else:
                check(len(mine) > 3000, "%s: Massive did not answer the comparison (%s); the stand-in listed %d" % (label, terr, len(mine)))
        o, _ = ours("https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&limit=3")
        say("the envelope: keys %s; a row's keys %s; stand_in %s; next_url host %s" % (
            sorted(o) if o else None, sorted((o or {}).get("results", [{}])[0]), (o or {}).get("stand_in"), str((o or {}).get("next_url", ""))[:52]))
        for market in ("crypto", "fx", "indices"):
            o, _ = ours("https://api.polygon.io/v3/reference/tickers?market=%s&active=true&limit=1000" % market)
            say("market=%s: %s" % (market, "%d rows on the first page, %s" % (len(o["results"]), o["stand_in"]) if o else "not answered (the kept list is older than %d days, or absent)" % MS.REFERENCE_STALE_DAYS))

        r.section("2. details")
        lines, mine_ok, theirs_ok, compared, funds = [], 0, 0, 0, []
        a, b = (now - timedelta(days=12)).date().isoformat(), now.date().isoformat()
        for t in NAMES:
            url = "https://api.polygon.io/v3/reference/tickers/%s" % t
            o, ms_ = ours(url)
            m, err = massive(url)
            mr, orr = (m or {}).get("results") or {}, (o or {}).get("results") or {}
            bars, _ = ours("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50" % (t, a, b))
            closes = [x.get("c") for x in (bars or {}).get("results") or []][-4:]
            shares = mr.get("weighted_shares_outstanding") or orr.get("weighted_shares_outstanding")
            if ("market_cap" in mr) != ("market_cap" in orr):
                funds.append(t)
            if mr.get("market_cap") and orr.get("market_cap") and shares and closes:
                compared += 1
                ip, tp = orr["market_cap"] / shares, mr["market_cap"] / shares
                mine_ok += 1 if abs(ip / closes[-1] - 1) < 0.002 else 0
                theirs_ok += 1 if any(abs(tp / c - 1) < 0.002 for c in closes) else 0
                lines.append("%s: ours %.2f a share (%s; %.0f ms) | Massive %.2f a share | the last closes on file %s" % (t, ip, (o or {}).get("stand_in"), ms_, tp, closes))
            else:
                lines.append("%s: ours cap %s | Massive cap %s%s (a fund carries none)" % (t, orr.get("market_cap"), mr.get("market_cap"), " [%s]" % err if err else ""))
        for line in lines[:7]:
            say(line)
        check(compared >= 8 and mine_ok == compared, "market cap: on %d of %d names ours is the banked share count x the newest close on file" % (mine_ok, compared))
        check(theirs_ok >= compared - 1, "market cap: on %d of %d names Massive's own figure is the same share count x one of the last four closes (it trails by a session at this hour)" % (theirs_ok, compared))
        check(not funds, "a name has a market cap from us exactly when it has one from Massive (differ: %s)" % funds)
        o, _ = ours("https://api.polygon.io/v3/reference/tickers/AAPL")
        same = sorted(k for k in ((massive("https://api.polygon.io/v3/reference/tickers/AAPL")[0] or {}).get("results") or {}) if k not in ((o or {}).get("results") or {}))
        check(o is not None and not same, "details carry every field Massive's do (missing: %s)" % same)

        r.section("3. related companies")
        agree = 0
        for t in NAMES[:6]:
            url = "https://api.polygon.io/v1/related-companies/%s" % t
            o, _ = ours(url)
            m, err = massive(url)
            a, b = [x.get("ticker") for x in (o or {}).get("results") or []], [x.get("ticker") for x in (m or {}).get("results") or []]
            agree += 1 if (o and len(set(a) & set(b)) >= max(1, len(b) - 3)) or (not b and not a) else 0
            say("%s: ours %s %s | Massive %s%s" % (t, a[:10], (o or {}).get("stand_in"), b[:10], " [%s]" % err if err else ""))
        check(agree >= 5, "related companies: %d of 6 names agree with Massive's own list (three names of slack; the bank rewrites one every eleven days)" % agree)

        r.section("4. the whole-market coin and currency files")
        for market in ("crypto", "fx"):
            for back in (1, 2):
                day = (now - timedelta(days=back)).date().isoformat()
                url = "https://api.polygon.io/v2/aggs/grouped/locale/global/market/%s/%s?adjusted=true" % (market, day)
                o, ms_ = ours(url)
                m, err = massive(url)
                orow = {x.get("T"): x for x in (o or {}).get("results") or []}
                mrow = {x.get("T"): x for x in (m or {}).get("results") or []}
                both = [t for t in orow if t in mrow and mrow[t].get("c")]
                near = sum(1 for t in both if abs(orow[t]["c"] / mrow[t]["c"] - 1) < 0.005)
                say("%s %s: ours %d rows %s (%.0f ms) | Massive %d rows%s; on both %d, close within 0.5%% on %d" % (
                    market, day, len(orow), (o or {}).get("stand_in"), ms_, len(mrow), " [%s]" % err if err else "", len(both), near))
                if o and mrow:
                    check(len(both) >= 0.9 * len(mrow) and near >= 0.97 * len(both), "%s %s: the kept file is Massive's file" % (market, day))
                elif mrow:
                    say("   %s %s is not kept (a weekend day of currencies, or the bank has not written it yet): the refusal would stand" % (market, day))
        o, _ = ours("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/%s?adjusted=true" % (now - timedelta(days=1)).date().isoformat())
        check(o is not None, "yesterday's whole-market coin file is kept: the 200-day engine has its newest day")

        r.section("5. dividends and splits")
        for what, t in (("dividends", "KO"), ("splits", "AAPL")):
            o, _ = ours("https://api.polygon.io/v3/reference/%s?ticker=%s&limit=1000" % (what, t))
            say("%s of %s: %s" % (what, t, "answered from the shelf, %d rows, %s" % (len(o["results"]), o["stand_in"]) if o else
                                  "NOT answered - no file of this ticker's whole history is on the shelf yet (data/warm/massive-standin/%s/). The refusal stands; "
                                  "justhodl-corporate-actions keeps the artifact it has (fixed in this change)" % what))

        r.section("6. the engines' own loops, Massive switched off for this process only")
        os.environ["MASSIVE_STANDIN_MODE"] = "off"
        MS._switch.update(at=0.0, mode="auto")
        PB.install()
        try:
            def get(url, timeout=40):
                with urllib.request.urlopen(url, timeout=timeout) as resp:
                    return json.loads(resp.read())
            # resilience: common_stock_universe
            out = set()
            for kind in ("CS", "ADRC"):
                url, pages = "https://api.polygon.io/v3/reference/tickers?type=%s&market=stocks&active=true&limit=1000&apiKey=REHEARSAL" % kind, 0
                while url and pages < 8:
                    j = get(url)
                    out.update(row.get("ticker") for row in j.get("results", []))
                    url = j.get("next_url")
                    url = (url + "&apiKey=REHEARSAL") if url else None
                    pages += 1
            check(4500 < len(out) < 8000, "the resilience engine's universe loop: %d common stocks and ADRs" % len(out))
            # upside-radar: fetch_etf_set
            etfs, url = set(), "https://api.polygon.io/v3/reference/tickers?market=stocks&active=true&limit=1000&apiKey=REHEARSAL"
            for _ in range(40):
                j = get(url)
                etfs.update(x.get("ticker") for x in j.get("results") or [] if x.get("type") and x["type"] != "CS")
                nxt = j.get("next_url")
                if not nxt:
                    break
                url = nxt + "&apiKey=REHEARSAL"
            check(len(etfs) > 5000 and "SPY" in etfs and "AAPL" not in etfs, "the upside radar's not-a-common-stock set: %d names, SPY in it, AAPL not" % len(etfs))
            # market-map / etf-flows: one name's details
            j = get("https://api.polygon.io/v3/reference/tickers/NVDA?apiKey=REHEARSAL")
            res = j.get("results") or {}
            check(bool(res.get("market_cap")) and bool(res.get("share_class_shares_outstanding") or res.get("weighted_shares_outstanding")),
                  "details through the door: NVDA market cap %s, shares %s" % (res.get("market_cap"), res.get("weighted_shares_outstanding")))
            # supply-chain-graph
            j = get("https://api.polygon.io/v1/related-companies/NVDA?apiKey=REHEARSAL")
            check(len(j.get("results") or []) >= 3, "related companies through the door: %s" % [x.get("ticker") for x in j.get("results") or []][:8])
            # crypto-ma200: grouped(date)
            day = (now - timedelta(days=1)).date().isoformat()
            j = get("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/%s?adjusted=true&apiKey=REHEARSAL" % day)
            coins = {}
            for row in j.get("results") or []:
                t = str(row.get("T", ""))
                sym = t[2:] if t.startswith("X:") else t
                if sym.endswith("USD") and row.get("c") not in (None, 0):
                    coins[sym[:-3]] = (float(row["c"]), float(row.get("v") or 0))
            check(len(coins) > 200 and "BTC" in coins, "the coin 200-day engine's day file through the door: %d coins against the dollar, BTC %s" % (len(coins), coins.get("BTC")))
            # what is not answered is the refusal the engine would meet
            for url in ("https://api.polygon.io/v3/reference/dividends?ticker=KO&limit=5&apiKey=REHEARSAL", "https://api.polygon.io/v2/reference/news?limit=5&apiKey=REHEARSAL",
                        "https://api.polygon.io/v3/reference/tickers?search=apple&apiKey=REHEARSAL"):
                try:
                    get(url)
                    say("answered: %s" % url.split("?")[0])
                except urllib.error.HTTPError as e:
                    say("not answered -> HTTP %s for %s (the key is not in the error: %s)" % (e.code, url.split("?")[0], "REHEARSAL" not in str(e.url)))
        except Exception as e:                               # noqa: BLE001
            check(False, "the loops failed: %s %s" % (type(e).__name__, clean(e)[:300]))
        finally:
            PB.uninstall()
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
        say("the stand-in's own count: %s" % json.dumps(MS.STATS))
        check(MS.STATS["errors"] == 0, "no error inside the stand-in (%d)" % MS.STATS["errors"])
        if fails:
            r.fail("REHEARSAL NOT CLEAN: %d finding(s)" % len(fails))
            raise SystemExit(1)
        r.ok("REHEARSAL CLEAN")


if __name__ == "__main__":
    main()
