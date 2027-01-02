#!/usr/bin/env python3
"""ops 7141 - the chart's proxy without Massive: the Worker's stand-in module run on the runner against real FMP,
beside Massive's own answers.  READ-ONLY: nothing is deployed, invoked or written; about forty light requests to FMP
and twelve to Massive.  The keys are handed to the node process through its environment and are never printed.

  1. quotes (the watchlist and the stream)
  2. daily bars, weeks, and bars finer than a day
  3. the forming tail
  4. what the chart's panels read
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7141_worker_stand_in_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
NODE = r'''
import {standInSnapshot, standInBars, standInReference} from %s;
const env = {FMP_KEY: process.env.JH_FMP};
const jobs = JSON.parse(process.env.JH_JOBS), out = {};
for (const [name, job] of Object.entries(jobs)) {
  const t0 = Date.now();
  try {
    out[name] = {ms: 0, got: job.kind === 'snapshot' ? await standInSnapshot(job.tickers, env) : job.kind === 'bars' ? await standInBars(job.q, env) : await standInReference(job.path, env)};
  } catch (e) { out[name] = {error: String(e).slice(0, 200)}; }
  out[name].ms = Date.now() - t0;
}
process.stdout.write(JSON.stringify(out));
'''


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    fkey = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
    mkey = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    fails = []
    now = datetime.now(timezone.utc)
    today, d = now.date().isoformat(), lambda n: (now - timedelta(days=n)).date().isoformat()
    names = ["AAPL", "MSFT", "NVDA", "SPY", "QQQ", "BRK.B", "TSLA", "JPM", "XOM", "IBIT", "PLTR", "GME"]
    jobs = {
        "quotes": {"kind": "snapshot", "tickers": names + ["NOPEX"]},
        "day": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "day", "from": d(400), "to": today}},
        "day_brk": {"kind": "bars", "q": {"ticker": "BRK.B", "mult": 1, "span": "day", "from": d(60), "to": today}},
        "week": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "week", "from": d(400), "to": today}},
        "month": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "month", "from": d(900), "to": today}},
        "m1": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "minute", "from": d(5), "to": today}},
        "m5": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 5, "span": "minute", "from": d(20), "to": today}},
        "m10": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 10, "span": "minute", "from": d(10), "to": today}},
        "m15": {"kind": "bars", "q": {"ticker": "SPY", "mult": 15, "span": "minute", "from": d(30), "to": today}},
        "h1": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "hour", "from": d(90), "to": today}},
        "h4": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 4, "span": "hour", "from": d(180), "to": today}},
        "tail": {"kind": "bars", "q": {"ticker": "AAPL", "mult": 1, "span": "day", "from": d(1), "to": today, "tail": True}},
        "news": {"kind": "ref", "path": "/v2/reference/news?ticker=AAPL&limit=20&order=desc&sort=published_utc"},
        "dividends": {"kind": "ref", "path": "/v3/reference/dividends?ticker=AAPL&limit=20&order=desc"},
        "splits": {"kind": "ref", "path": "/v3/reference/splits?ticker=AAPL&limit=12&order=desc"},
        "ticker": {"kind": "ref", "path": "/v3/reference/tickers/AAPL"},
        "ticker_etf": {"kind": "ref", "path": "/v3/reference/tickers/SPY"},
        "related": {"kind": "ref", "path": "/v1/related-companies/AAPL"},
        "snapshot": {"kind": "ref", "path": "/v2/snapshot/locale/us/markets/stocks/tickers/AAPL"},
        "rsi": {"kind": "ref", "path": "/v1/indicators/rsi/AAPL?timespan=day&window=14&limit=30&order=desc"},
        "sma": {"kind": "ref", "path": "/v1/indicators/sma/AAPL?timespan=day&window=50&limit=30&order=desc"},
        "ema": {"kind": "ref", "path": "/v1/indicators/ema/AAPL?timespan=day&window=20&limit=30&order=desc"},
        "macd": {"kind": "ref", "path": "/v1/indicators/macd/AAPL?timespan=day&limit=30&order=desc"},
        "short": {"kind": "ref", "path": "/stocks/v1/short-interest?ticker=AAPL&limit=8"},
    }
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        def massive(path):
            for attempt in range(2):
                time.sleep(1.3)
                try:
                    with urllib.request.urlopen(urllib.request.Request("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + mkey, "User-Agent": "JustHodl-ops/1.0"}), timeout=25) as resp:
                        return json.loads(resp.read()), None
                except urllib.error.HTTPError as e:
                    if e.code == 429 and not attempt:
                        time.sleep(15)
                        continue
                    return None, "HTTP %s" % e.code
                except Exception as e:                       # noqa: BLE001
                    return None, type(e).__name__
            return None, "HTTP 429"

        r.heading("7141 - the chart's proxy without Massive: the Worker's stand-in on the runner (read-only), %s" % now.isoformat(timespec="minutes"))
        module = (ROOT / "cloudflare" / "workers" / "justhodl-data-proxy" / "src" / "massive-standin.js").as_uri()
        with tempfile.TemporaryDirectory() as tmp:
            script = Path(tmp) / "run.mjs"
            script.write_text(NODE % json.dumps(module))
            run = subprocess.run(["node", str(script)], capture_output=True, text=True, timeout=240, env={**os.environ, "JH_FMP": fkey, "JH_JOBS": json.dumps(jobs)})
        if run.returncode != 0:
            check(False, "node ended with %s: %s" % (run.returncode, clean(run.stderr.replace(fkey, "***"))[-400:]))
            raise SystemExit(1)
        check(fkey not in run.stdout and "apikey" not in run.stdout.lower(), "nothing the stand-in returns carries the key or an address with one")
        out = json.loads(run.stdout)
        say("time taken, ms: %s" % {k: v.get("ms") for k, v in out.items()})
        errors = {k: v["error"] for k, v in out.items() if v.get("error")}
        check(not errors, "no job threw: %s" % errors)
        got = {k: v.get("got") for k, v in out.items()}

        r.section("1. quotes")
        snap = got["quotes"] or {}
        mine = {t["ticker"]: t for t in snap.get("tickers") or []}
        check(set(mine) == set(names), "every name asked is answered under its own spelling (%s); a name FMP does not know is left out" % sorted(mine))
        m, why = massive("/v2/snapshot/locale/us/markets/stocks/tickers?tickers=" + ",".join(names))
        if m:
            theirs = {t["ticker"]: t for t in m.get("tickers") or []}
            diffs = []
            for t in names:
                a, b = mine.get(t), theirs.get(t)
                if not a or not b:
                    continue
                diffs.append(abs(a["day"]["c"] / ((b.get("day") or {}).get("c") or a["day"]["c"]) - 1))
                if t in ("AAPL", "BRK.B"):
                    say("%s - stand-in: day %s prev %s change %s%% stamp %s | Massive: day.c %s min.c %s prev %s" % (
                        t, json.dumps(a["day"]), a.get("prevDay"), a.get("todaysChangePerc"), datetime.fromtimestamp(a["updated"] / 1e9, timezone.utc).isoformat(timespec="seconds"),
                        (b.get("day") or {}).get("c"), (b.get("min") or {}).get("c"), (b.get("prevDay") or {}).get("c")))
            prev_same = sum(1 for t in names if t in mine and t in theirs and (theirs[t].get("prevDay") or {}).get("c") and abs(mine[t]["prevDay"]["c"] / theirs[t]["prevDay"]["c"] - 1) < 0.002)
            check(diffs and statistics.median(diffs) < 0.003, "the session's price is Massive's day close within 0.3%% (median apart %.3f%%, worst %.2f%%); the close before agrees on %d of %d" % (
                100 * statistics.median(diffs), 100 * max(diffs), prev_same, len(diffs)))
        else:
            say("Massive snapshot: %s" % why)

        r.section("2. bars")
        def bars(name):
            return (got.get(name) or {}).get("results") or []

        def stamp(ms):
            return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="minutes")
        for name, path in (("day", "/v2/aggs/ticker/AAPL/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(400), today)),
                           ("day_brk", "/v2/aggs/ticker/BRK.B/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(60), today)),
                           ("week", "/v2/aggs/ticker/AAPL/range/1/week/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(400), today)),
                           ("m5", "/v2/aggs/ticker/AAPL/range/5/minute/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(20), today)),
                           ("m15", "/v2/aggs/ticker/SPY/range/15/minute/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(30), today)),
                           ("h1", "/v2/aggs/ticker/AAPL/range/1/hour/%s/%s?adjusted=true&sort=asc&limit=50000" % (d(90), today))):
            mine_b = bars(name)
            m, why = massive(path)
            if not mine_b:
                check(False, "%s: the stand-in gave no bars" % name)
                continue
            if not m:
                say("%s: stand-in %d bars %s .. %s; Massive %s" % (name, len(mine_b), stamp(mine_b[0]["t"]), stamp(mine_b[-1]["t"]), why))
                continue
            theirs = {x["t"]: x for x in m.get("results") or []}
            both = [b for b in mine_b if b["t"] in theirs]
            close = sum(1 for b in both if abs(b["c"] / theirs[b["t"]]["c"] - 1) <= 0.002)
            say("%s: stand-in %d bars %s .. %s; Massive %d bars %s .. %s; on the same stamp %d; close within 0.2%% on %d" % (
                name, len(mine_b), stamp(mine_b[0]["t"]), stamp(mine_b[-1]["t"]), len(theirs), stamp(min(theirs)) if theirs else None, stamp(max(theirs)) if theirs else None, len(both), close))
            if name in ("day", "day_brk", "m5", "m15"):
                check(len(both) >= 0.9 * len(mine_b) and close >= 0.97 * max(1, len(both)), "%s: the stand-in's bars sit on Massive's stamps and agree with them" % name)
        for name in ("month", "m1", "m10", "h4"):
            b = bars(name)
            say("%s: %d bars %s .. %s (%s)" % (name, len(b), stamp(b[0]["t"]) if b else None, stamp(b[-1]["t"]) if b else None, ((got.get(name) or {}).get("stand_in") or {}).get("source")))
            check(bool(b) and all(y["t"] > x["t"] for x, y in zip(b, b[1:])), "%s: bars, oldest first, none twice" % name)
        sess = {}
        for b in bars("m5"):
            day = stamp(b["t"])[:10]
            sess[day] = sess.get(day, 0) + 1
        say("5-minute bars a session: %s" % dict(sorted(sess.items())[-6:]))

        r.section("3. the forming tail")
        say("tail: %s" % json.dumps(got.get("tail"))[:400])
        day_last = bars("day")[-1] if bars("day") else None
        say("the newest daily bar from FMP: %s" % (dict(day_last, at=stamp(day_last["t"])) if day_last else None))

        r.section("4. what the chart's panels read")
        for name in ("news", "dividends", "splits", "ticker", "ticker_etf", "related", "snapshot", "rsi", "sma", "ema", "macd", "short"):
            g = got.get(name)
            if not g:
                say("%s: no stand-in answer%s" % (name, " (expected: FMP has no short interest)" if name == "short" else ""))
                continue
            body = g.get("body") or {}
            res = body.get("results") if "results" in body else body.get("ticker")
            one = res[0] if isinstance(res, list) and res else (res.get("values", [None])[0] if isinstance(res, dict) and "values" in res else res)
            say("%s: %s; one: %s" % (name, "%d rows" % len(res) if isinstance(res, list) else ("%d values" % len(res["values"]) if isinstance(res, dict) and "values" in res else "one object"), json.dumps(one)[:330]))
        check(all(got.get(k) for k in ("news", "dividends", "splits", "ticker", "related", "snapshot", "rsi", "sma", "ema", "macd")) and not got.get("short"), "every panel FMP can fill is filled; short interest is not made up")
        dump = json.dumps(got)
        check(not re.search(r'"(cusip|isin|figi|cik|sedol|lei)"', dump, re.I) and "image" not in dump.lower(), "no identifier and no logo address is passed on")
        m, why = massive("/v1/indicators/rsi/AAPL?timespan=day&window=14&limit=3&order=desc")
        mine_rsi = (((got.get("rsi") or {}).get("body") or {}).get("results") or {}).get("values") or []
        if m and mine_rsi:
            their = (m.get("results") or {}).get("values") or []
            say("RSI 14 - stand-in %s | Massive %s" % ([(stamp(v["timestamp"])[:10], round(v["value"], 2)) for v in mine_rsi[:3]], [(stamp(v["timestamp"])[:10], round(v["value"], 2)) for v in their[:3]]))
        m, why = massive("/v1/indicators/sma/AAPL?timespan=day&window=50&limit=3&order=desc")
        mine_sma = (((got.get("sma") or {}).get("body") or {}).get("results") or {}).get("values") or []
        if m and mine_sma:
            their = (m.get("results") or {}).get("values") or []
            say("SMA 50 - stand-in %s | Massive %s" % ([(stamp(v["timestamp"])[:10], round(v["value"], 2)) for v in mine_sma[:3]], [(stamp(v["timestamp"])[:10], round(v["value"], 2)) for v in their[:3]]))
        news = ((got.get("news") or {}).get("body") or {}).get("results") or []
        m, why = massive("/v2/reference/news?ticker=AAPL&limit=3&order=desc&sort=published_utc")
        say("newest headline times - stand-in %s | Massive %s (now %s)" % ([n["published_utc"] for n in news[:3]], [n.get("published_utc") for n in (m or {}).get("results", [])[:3]] if m else why, now.isoformat(timespec="minutes")))
        check(not news or all(n["published_utc"] and n["published_utc"] <= (now + timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%SZ") for n in news), "no headline is stamped in the future (FMP's news clock is read as New York's)")
        r.kv(failed_checks=len(fails))
        if fails:
            raise SystemExit(1)
        r.ok("the rehearsal is clean")


if __name__ == "__main__":
    main()
