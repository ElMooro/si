#!/usr/bin/env python3
"""ops 7270 - read only, re-runnable: stand-in 1.8.0 on the real warehouse, beside Massive.

Khalid, 2026-12-06: "Ok now keep finishing the massive stuff so we can cancel it".

ops 7269 measured what the fleet still sends on to Massive. Two of the four kinds are days the warehouse has nothing
for by nature: a market holiday (three engines ask the year's holidays again at every run) and the coins' newest day
(Massive's own file reaches the bank eleven hours into the next day; the coin engine asks at 00:40 UTC). 1.8.0 answers
the first as Massive does (no results) where a bank has written the day down as no session. The second it does NOT
answer from the coin bank's copy built at midnight: this op measured that copy at 38% of the day's dollars (section 3),
and ops 7271 that FMP fills a day's row in afterwards. This op runs the module of the checkout on the real bucket:

  1. every weekday of the last 330 days without a file, and two weekend days: answered, and from which record;
     the same day asked of Massive (two small questions) - same counts, same status, no results
  2. a session day is still the file as kept; today and tomorrow are not answered
  3. the coins: yesterday and the day before - what is kept where, what the stand-in answers; the built copy beside
     Massive's own file of the newest day both have
  4. the three engines' own reading of the answer, with Massive switched off for this process: nothing reaches Massive
Nothing is written. No engine is run. Massive is asked twice; its key travels in a header and is never logged.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import os
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7270_standin_1_8_rehearsal"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>")]
STOCKS = "https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true"
COINS = "https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/%s?adjusted=true"


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def head(key):
            try:
                return s3.head_object(Bucket=BUCKET, Key=key)
            except Exception:  # noqa: BLE001
                return None

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def ours(url):
            raw = MS.stand_in(url, now)
            return json.loads(raw) if raw else None

        r.heading("ops 7270 - stand-in 1.8.0 on the real warehouse, beside Massive (read only)")
        check(MS.VERSION == "1.8.0", "the module of the checkout is stand-in %s" % MS.VERSION)

        r.section("1. days without a session")
        held = set()
        for y in (now.year - 1, now.year):
            token = None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": "data/warm/polygon-full/grouped/%d/" % y, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                held |= {m.group(1) for o in page.get("Contents") or [] for m in [re.search(r"/(\d{4}-\d{2}-\d{2})\.json\.gz$", o["Key"])] if m}
                token = page.get("NextContinuationToken")
                if not token:
                    break
        newest = max(held)
        missing, d = [], now.date()
        for _ in range(330):
            d -= timedelta(days=1)
            if d.weekday() < 5 and d.isoformat() not in held:
                missing.append(d.isoformat())
        full = read("data/warm/polygon-full/manifest.json")
        us = read("data/warm/us-eod/manifest.json")
        r.log("the whole-market bank has written down %d days without a session (newest %s); the FMP day-file bank %d (%s)" % (
            len(full.get("holidays") or []), (sorted(full.get("holidays") or [None]))[-1], len(us.get("no_session") or {}), sorted(us.get("no_session") or {})[-3:]))
        answered, silent = [], []
        for x in sorted(missing):
            got = ours(STOCKS % x)
            (answered if got else silent).append(x)
            r.log("    %s %s: %s" % (x, datetime.strptime(x, "%Y-%m-%d").strftime("%a"), "%s" % got["stand_in"]["source"] if got else "not answered (no bank has written it down)"))
        check(missing and not silent and all(ours(STOCKS % x).get("resultsCount") == 0 and "results" not in ours(STOCKS % x) for x in answered),
              "all %d weekdays of the last 330 days without a file are answered as days without a session%s" % (len(missing), "" if not silent else "; NOT answered: %s" % silent))
        sat = now.date()
        while sat.weekday() != 5:
            sat -= timedelta(days=1)
        sun = sat + timedelta(days=1) if sat + timedelta(days=1) < now.date() else sat - timedelta(days=6)
        check(all((ours(STOCKS % x.isoformat()) or {}).get("resultsCount") == 0 for x in (sat, sun)), "a Saturday (%s) and a Sunday (%s) are answered the same way" % (sat, sun))
        try:
            ssm = boto3.client("ssm", region_name="us-east-1")
            key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
            same = []
            for x in (sorted(missing)[-1], sat.isoformat()):
                with urllib.request.urlopen(urllib.request.Request(STOCKS % x, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=60) as resp:
                    theirs = json.loads(resp.read())
                mine = ours(STOCKS % x)
                pick = lambda doc: {k: doc.get(k) for k in ("adjusted", "queryCount", "resultsCount", "status")} | {"results": "results" in doc}      # noqa: E731
                same.append(pick(theirs) == pick(mine))
                r.log("    %s: Massive %s | the warehouse %s" % (x, json.dumps(pick(theirs)), json.dumps(pick(mine))))
            check(all(same), "for a holiday and a Saturday the warehouse's answer has Massive's own counts, status and no results")
        except Exception as e:  # noqa: BLE001
            check(False, "Massive could not be asked: %s" % type(e).__name__)

        r.section("2. a session day, today and tomorrow")
        raw = MS.stand_in(STOCKS % newest, now)
        kept = s3.get_object(Bucket=BUCKET, Key="data/warm/polygon-full/grouped/%s/%s.json.gz" % (newest[:4], newest))["Body"].read()
        check(raw is not None and raw == gzip.decompress(kept), "the newest session (%s) is still the file as kept, byte for byte (%s bytes)" % (newest, format(len(raw or b""), ",")))
        ahead = [x.isoformat() for x in (now.date(), now.date() + timedelta(days=1), now.date() + timedelta(days=2)) if x.weekday() < 5]
        check(all(ours(STOCKS % x) is None for x in ahead), "a weekday that is today or still to come is not answered: %s" % ahead)

        r.section("3. the coins' newest days")
        for back in (1, 2, 3):
            x = (now.date() - timedelta(days=back)).isoformat()
            places = {name: head("data/warm/%s/grouped-crypto/%s/%s.json.gz" % (root, x[:4], x)) for name, root in
                      (("shelf", "massive-standin"), ("bank", "polygon-bank"), ("built", "massive-standin/_built"))}
            got = ours(COINS % x)
            r.log("    %s: %s | the stand-in: %s" % (x, ", ".join("%s %s" % (k, v["LastModified"].strftime("%m-%d %H:%M") if v else "-") for k, v in places.items()),
                                                 "%d coins from %s" % (len(got["results"]), got["stand_in"]["source"]) if got else "nothing"))
        def beside(x):
            a = {row["T"]: row for row in read("data/warm/massive-standin/_built/grouped-crypto/%s/%s.json.gz" % (x[:4], x)).get("results") or []}
            b = {row["T"]: row for row in read("data/warm/polygon-bank/grouped-crypto/%s/%s.json.gz" % (x[:4], x)).get("results") or [] if row.get("c")}
            usd = [t for t in b if t.endswith("USD")]
            on = [t for t in usd if t in a]
            gaps = sorted(abs(a[t]["c"] / b[t]["c"] - 1) for t in on)
            ratio = sorted((a[t]["v"] * a[t]["c"]) / (b[t]["v"] * b[t]["c"]) for t in on if a[t].get("v") and b[t].get("v"))
            big = sorted(usd, key=lambda t: -(b[t].get("v") or 0) * b[t]["c"])[:60]
            big_on = [t for t in big if t in a]
            return {"built": len(a), "massive": len(usd), "both": len(on), "within_1pct": sum(1 for g in gaps if g <= 0.01), "within_3pct": sum(1 for g in gaps if g <= 0.03),
                    "median_gap_pct": round(100 * gaps[len(gaps) // 2], 3) if gaps else None, "dollars_ratio": round(ratio[len(ratio) // 2], 2) if ratio else None,
                    "largest_60_in_built": len(big_on), "largest_60_within_1pct": sum(1 for t in big_on if abs(a[t]["c"] / b[t]["c"] - 1) <= 0.01),
                    "largest_60_dollars_ratio": round(sorted((a[t]["v"] * a[t]["c"]) / (b[t]["v"] * b[t]["c"]) for t in big_on if a[t].get("v") and b[t].get("v"))[len(big_on) // 2], 2) if big_on else None}

        seen = []
        for back in range(1, 9):
            x = (now.date() - timedelta(days=back)).isoformat()
            hb = head("data/warm/massive-standin/_built/grouped-crypto/%s/%s.json.gz" % (x[:4], x))
            if hb and head("data/warm/polygon-bank/grouped-crypto/%s/%s.json.gz" % (x[:4], x)):
                st = beside(x)
                hours = (hb["LastModified"] - datetime.strptime(x, "%Y-%m-%d").replace(tzinfo=timezone.utc) - timedelta(days=1)).total_seconds() / 3600.0
                seen.append((x, hours, st))
                r.log("    built copy of %s (written %.1f h after the day ended) beside Massive's own: %s" % (x, hours, json.dumps(st)))
        settled = [st for _, hours, st in seen if hours >= 20]
        early = [st for _, hours, st in seen if hours < 20]
        settled = [(x, st) for x, hours, st in seen if hours >= 20 and x >= "2026-12-02"]             # the volume factor exists since the copy of 2 December
        early = [st for _, hours, st in seen if hours < 20]
        check(bool(settled) and all(st["largest_60_within_1pct"] >= 0.85 * st["largest_60_in_built"] and 0.5 <= (st["largest_60_dollars_ratio"] or 0) <= 2.0 for _, st in settled),
              "a built copy written a day after its day ended agrees with Massive's own on the largest coins (%d such days)" % len(settled))
        if early:
            st = early[0]
            r.warn("a built copy written minutes after midnight is NOT a finished day: of Massive's 60 largest coins %d are in it, %d within 1%% of Massive's close, but dollars traded are %s of Massive's" % (
                st["largest_60_in_built"], st["largest_60_within_1pct"], st["largest_60_dollars_ratio"]))
        newest_day = (now.date() - timedelta(days=1)).isoformat()
        if head("data/warm/massive-standin/_built/grouped-crypto/%s/%s.json.gz" % (newest_day[:4], newest_day)) and not head("data/warm/polygon-bank/grouped-crypto/%s/%s.json.gz" % (newest_day[:4], newest_day)):
            check(ours(COINS % newest_day) is None, "the stand-in does not answer %s from the copy built at midnight" % newest_day)
        y = (now.date() - timedelta(days=1)).isoformat()
        got = ours(COINS % y)
        if got:
            r.log("yesterday (%s) is answered now: %d coins, %s" % (y, len(got["results"]), got["stand_in"]["source"]))
        else:
            r.warn("yesterday (%s) is not answered at this hour (%s UTC): neither Massive's file nor a built copy is kept yet" % (y, now.strftime("%H:%M")))

        r.section("4. the engines' own reading, with Massive switched off for this process")
        reached = []
        real_open = urllib.request.OpenerDirector.open

        def counted(self, fullurl, data=None, timeout=None):
            url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else str(fullurl)
            if "api.polygon.io" in url or "api.massive.com" in url:
                reached.append(clean(url.split("?")[0]))
            return real_open(self, fullurl, data, timeout) if timeout is not None else real_open(self, fullurl, data)
        urllib.request.OpenerDirector.open = counted
        os.environ["MASSIVE_STANDIN_MODE"] = "off"
        MS.uninstall()
        MS.install()
        try:
            def grouped(url):                                       # as breadth-thrust, ma200-reclaim and supply-chain-graph read it
                try:
                    with urllib.request.urlopen(urllib.request.Request(url + "&apiKey=none", headers={"User-Agent": "justhodl/1.0"}), timeout=30) as resp:
                        return "answer", len(json.loads(resp.read()).get("results") or [])
                except urllib.error.HTTPError as e:
                    return "HTTP %s" % e.code, 0
                except Exception as e:  # noqa: BLE001
                    return type(e).__name__, 0
            hol = grouped(STOCKS % sorted(missing)[-1])
            ses = grouped(STOCKS % newest)
            coin = grouped(COINS % (now.date() - timedelta(days=2)).isoformat())
            opt = grouped("https://api.polygon.io/v3/snapshot/options/SPY?limit=10")
            check(hol == ("answer", 0), "a holiday: %s with %d rows (the engines take it for a day without a session and go on)" % hol)
            check(ses[0] == "answer" and ses[1] > 8000, "a session: %s with %s rows" % (ses[0], format(ses[1], ",")))
            check(coin[0] == "answer" and coin[1] > 200, "the coins two days back: %s with %d rows" % coin)
            check(opt[0] == "HTTP 403", "an option chain, which the warehouse does not hold: %s, as a closed account answers" % opt[0])
            # the corporate actions engine's own question: one day's bar as traded, a session over a year old.  A name the
            # warehouse keeps is answered; a name it does not keep is "not found" (HTTP 404), never a closed account's 403,
            # which that engine reads as the floor of the whole account's history (it would stop asking for everyone's older dividends)
            one = "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=false"
            old = "2025-06-13"                                    # a Friday
            kept = grouped(one % ("AAPL", old, old))
            sunday = grouped(one % ("AAPL", "2025-06-15", "2025-06-15"))
            unkept = [grouped(one % (t, old, old))[0] for t in ("ZZZQ", "ET")]
            prev = grouped("https://api.polygon.io/v2/aggs/ticker/ZZZQ/prev?adjusted=true")
            check(kept == ("answer", 1), "a kept name's bar as traded, a session over a year old (AAPL %s): %s with %d row" % ((old,) + kept))
            check(sunday == ("answer", 0), "the same name on a Sunday: %s with %d rows (the engine walks back a day)" % sunday)
            check(unkept[0] == "HTTP 404" and prev[0] == "HTTP 404", "a name nobody keeps (made up): bars %s, previous close %s - not found, not a closed account's refusal" % (unkept[0], prev[0]))
            r.log("    a listed name the price bank does not keep (ET): %s" % unkept[1])
            check(not reached, "nothing reached Massive: %s" % (reached or "no request"))
        finally:
            MS.uninstall()
            urllib.request.OpenerDirector.open = real_open
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
        r.kv(failures=len(fails), version=MS.VERSION)


if __name__ == "__main__":
    main()
