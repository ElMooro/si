#!/usr/bin/env python3
"""ops 7171 - REHEARSAL of stand-in 1.2.0 (aws/shared/massive_standin.py as it is in the repo), on the runner, against
the live bucket and against Massive's own answers while Massive still answers.

READ-ONLY.  No function is invoked, nothing is written, no switch is set.  Massive is asked about thirty small questions
with the key from SSM (sent as a header, never in a URL that is logged); the stand-in reads the bucket only.

  1. bars as traded (adjusted=false): one day before a split or an ex-dividend date, the way corporate-actions asks
  2. monthly bars the way the daily report asks for its all-time highs, and how Massive widens a window to whole months
  3. a coin's volume: coins, as Massive's is (the sources keep dollars)
  4. the six doors: each engine's entry module on the runner with Massive switched off for this process only -
     the door puts the stand-in in place, the daily report's evidence request is left to Massive
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import importlib.util
import io
import json
import os
import re
import sys
import time
import types
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7171_standin_as_traded_months_doors_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
# (ticker, day asked) - the session before a split took effect, or an ordinary pre-ex day
AS_TRADED = [("NVDA", "2024-06-07"), ("WMT", "2024-02-23"), ("CMG", "2024-06-25"), ("AVGO", "2024-07-12"), ("NFLX", "2025-11-14"),
             ("AAPL", "2026-08-07"), ("KO", "2026-09-11"), ("MSFT", "2026-11-18"), ("NVDA", "2023-06-01"), ("SPY", "2026-09-17"),
             ("KO", "2026-09-12")]                       # a Saturday: an empty answer
MONTHS = ["SPY", "AAPL", "NVDA", "I:SPX"]
DOORED = ["justhodl-accumulation-radar", "justhodl-ai-chat", "justhodl-daily-report-v3",
          "justhodl-stock-analyzer", "justhodl-symbol-dictionary", "justhodl-tape-reader"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def near(a, b, tol):
    return a is not None and b is not None and abs(a - b) <= tol * max(abs(a), abs(b), 1e-9)


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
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
        r.heading("7171 - stand-in %s: bars as traded, months, coin volume, the doors (read-only), %s" % (MS.VERSION, now.isoformat(timespec="minutes")))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        true_open = urllib.request.OpenerDirector.open
        last = {"at": 0.0, "asked": 0}

        def massive(url, tries=3):
            for n in range(tries):
                wait = 1.3 - (time.time() - last["at"])
                if wait > 0:
                    time.sleep(wait)
                last["at"] = time.time()
                last["asked"] += 1
                req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with true_open(urllib.request.build_opener(), req, None, 30) as resp:
                        return json.loads(resp.read()), None
                except urllib.error.HTTPError as e:
                    if e.code == 429 and n + 1 < tries:
                        time.sleep(20)
                        continue
                    return None, "HTTP %s" % e.code
                except Exception as e:  # noqa: BLE001
                    return None, type(e).__name__
            return None, "HTTP 429"

        def ours(url):
            raw = MS.stand_in(url, datetime.now(timezone.utc))
            return json.loads(raw) if raw else None

        base = "https://api.polygon.io"
        check(MS.VERSION == "1.2.0", "the module on the runner is stand-in %s" % MS.VERSION)

        # ------------------------------------------------------------------ 1. bars as traded
        r.section("1. bars as traded (adjusted=false), one day, the way corporate-actions asks")
        same = compared = floor = 0
        for ticker, day in AS_TRADED:
            url = "%s/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=false&limit=5" % (base, ticker, day, day)
            theirs, err = massive(url)
            mine = ours(url)
            if err:
                floor += err == "HTTP 403"
                say("   %-5s %s  Massive: %s | ours: %s" % (ticker, day, err, (mine or {}).get("results") and mine["results"][0].get("c") if mine else "no answer"))
                continue
            t = (theirs.get("results") or [None])[0]
            m = ((mine or {}).get("results") or [None])[0]
            if t is None:
                check(mine is not None and not mine.get("results"), "%s %s: Massive holds no bar; ours is an empty answer too (%s)" % (
                    ticker, day, "no answer" if mine is None else "%d rows" % len(mine.get("results") or [])))
                continue
            compared += 1
            ok = m is not None and near(m.get("c"), t.get("c"), 0.002) and near(m.get("o"), t.get("o"), 0.002) and near(m.get("v"), t.get("v"), 0.03)
            same += ok
            adj, _e = massive("%s/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&limit=5" % (base, ticker, day, day))
            a = ((adj or {}).get("results") or [{}])[0]
            say("   %-5s %s  as traded close %s (Massive) / %s (ours) | adjusted close %s | volume %s / %s | from %s%s" % (
                ticker, day, t.get("c"), m and m.get("c"), a.get("c"), t.get("v"), m and m.get("v"),
                (mine or {}).get("stand_in", {}).get("source"), "" if ok else "   <-- DIFFERENT"))
        check(compared >= 5 and same == compared, "as traded: %d of %d days equal Massive's own (close and open within 0.2%%, volume within 3%%); %d days are older than the plan keeps" % (
            same, compared, floor))

        # ------------------------------------------------------------------ 2. months
        r.section("2. monthly bars: the daily report's all-time-high request, and a window inside two months")
        for ticker in MONTHS:
            url = "%s/v2/aggs/ticker/%s/range/1/month/1990-01-01/2026-12-31?adjusted=true&sort=desc&limit=5000" % (base, ticker)
            theirs, err = massive(url)
            mine = ours(url)
            if err or not (theirs or {}).get("results"):
                say("   %-6s Massive: %s | ours: %s months" % (ticker, err or "no results", len((mine or {}).get("results") or []) if mine else "no answer"))
                continue
            T = {x["t"]: x for x in theirs["results"]}
            M = {x["t"]: x for x in (mine or {}).get("results") or []}
            both = sorted(set(T) & set(M))
            done = both[:-1]                                                # the running month moves while it is asked
            eq = sum(1 for t in done if all(near(T[t].get(k), M[t].get(k), 0.003) for k in ("o", "h", "l", "c")))
            vol = sum(1 for t in done if T[t].get("v") is None or near(T[t].get("v"), M[t].get("v"), 0.03))
            hi_t, hi_m = max(theirs["results"], key=lambda x: x.get("h", 0)), max(mine["results"], key=lambda x: x.get("h", 0)) if mine else {}
            first = lambda d: datetime.fromtimestamp(min(d) / 1000, tz=timezone.utc).strftime("%Y-%m") if d else None      # noqa: E731
            say("   %-6s months: Massive %d (from %s), ours %d (from %s), on the same stamp %d | finished months equal: prices %d/%d, volume %d/%d" % (
                ticker, len(T), first(T), len(M), first(M), len(both), eq, len(done), vol, len(done)))
            say("          all-time high: Massive %s in %s | ours %s in %s" % (
                hi_t.get("h"), datetime.fromtimestamp(hi_t["t"] / 1000, tz=timezone.utc).strftime("%Y-%m"),
                hi_m.get("h"), datetime.fromtimestamp(hi_m["t"] / 1000, tz=timezone.utc).strftime("%Y-%m") if hi_m else None))
            check(mine is not None and len(both) >= min(len(T), len(M)) - 1 and len(done) and eq >= 0.98 * len(done),
                  "%s: our months sit on Massive's stamps and %d of %d finished months have its prices" % (ticker, eq, len(done)))
            check(near(hi_t.get("h"), hi_m.get("h"), 0.003) or len(M) > len(T), "%s: the all-time high is the same (or ours looks further back)" % ticker)
        url = "%s/v2/aggs/ticker/SPY/range/1/month/2026-08-15/2026-10-15?adjusted=true&sort=asc&limit=5000" % base      # Massive counts its limit in DAYS read, not in months given
        theirs, err = massive(url)
        mine = ours(url)
        stamp = lambda d: [datetime.fromtimestamp(x["t"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M") for x in (d or {}).get("results") or []]      # noqa: E731
        say("   a window 2026-08-15 .. 2026-10-15: Massive's months %s | ours %s" % (err or stamp(theirs), stamp(mine)))
        check(not err and stamp(theirs) == stamp(mine), "a window that starts and ends inside a month gives the same months as Massive's")

        # ------------------------------------------------------------------ 3. a coin's volume
        r.section("3. a coin's volume is coins")
        frm, to = (now - timedelta(days=9)).date().isoformat(), (now - timedelta(days=2)).date().isoformat()
        for coin in ("X:BTCUSD", "X:ETHUSD", "X:SOLUSD"):
            url = "%s/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50" % (base, coin, frm, to)
            theirs, err = massive(url)
            mine = ours(url)
            T = {x["t"]: x for x in (theirs or {}).get("results") or []}
            M = {x["t"]: x for x in (mine or {}).get("results") or []}
            both = sorted(set(T) & set(M))
            ratios = sorted(M[t]["v"] / T[t]["v"] for t in both if T[t].get("v") and M[t].get("v"))
            closes = sum(1 for t in both if near(T[t]["c"], M[t]["c"], 0.01))
            mid = ratios[len(ratios) // 2] if ratios else None
            say("   %-9s days on the same stamp %d of %d | closes within 1%%: %d | our coins traded / Massive's: median %s (worldwide against Massive's venues)" % (
                coin, len(both), len(T), closes, round(mid, 2) if mid else err))
            check(mid is not None and 0.5 <= mid <= 60, "%s: the volume is in coins (ours is %sx Massive's count, not tens of thousands of times)" % (coin, round(mid, 2) if mid else None))

        # ------------------------------------------------------------------ 4. the doors
        r.section("4. the six doors, with Massive switched off for this process only")
        os.environ["MASSIVE_STANDIN_MODE"] = "off"
        MS._switch.update(at=0.0, mode="auto")
        asked = []

        def no_network(self, fullurl, data=None, timeout=None):
            url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else str(fullurl)
            asked.append(url)
            raise urllib.error.HTTPError(clean(url), 403, "closed account (rehearsal)", None, io.BytesIO(b"{}"))

        kept = sys.modules.get("lambda_function")
        try:
            for fn in DOORED:
                MS.uninstall()
                urllib.request.OpenerDirector.open = no_network
                os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
                engine = types.ModuleType("lambda_function")
                engine.lambda_handler = lambda event, context: "the engine's own handler"
                sys.modules["lambda_function"] = engine
                path = ROOT / "aws" / "lambdas" / fn / "source" / "massive_door.py"
                spec = importlib.util.spec_from_file_location("massive_door_%s" % fn.replace("-", "_"), str(path))
                door = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(door)
                cfg = json.loads((ROOT / "aws" / "lambdas" / fn / "config.json").read_text())
                del asked[:]
                got = {}
                for label, url in (("previous close", base + "/v2/aggs/ticker/AAPL/prev?adjusted=true&apiKey=K"),
                                   ("a year of days", base + "/v2/aggs/ticker/SPY/range/1/day/%s/%s?adjusted=true&sort=desc&limit=250&apiKey=K" % (
                                       (now - timedelta(days=400)).date().isoformat(), now.date().isoformat())),
                                   ("the whole market", base + "/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true&apiKey=K" % MS._last_completed_session(now).isoformat()),
                                   ("one snapshot", base + "/v2/snapshot/locale/us/markets/stocks/tickers/MSFT?apiKey=K"),
                                   ("details", base + "/v3/reference/tickers/NVDA?apiKey=K")):
                    try:
                        with urllib.request.urlopen(url, timeout=30) as resp:
                            d = json.loads(resp.read())
                        res = d.get("results")
                        got[label] = len(res) if isinstance(res, list) else ("yes" if (res or d.get("ticker")) else "empty")
                    except urllib.error.HTTPError as e:
                        got[label] = "HTTP %s" % e.code
                evidence = urllib.request.Request(base + "/v2/aggs/ticker/AAPL/range/1/day/2026-11-01/2026-12-01?adjusted=true&sort=desc&limit=50000",
                                                  headers={"Authorization": "Bearer rehearsal"})
                try:
                    urllib.request.build_opener().open(evidence, timeout=10)
                    left = "ANSWERED"
                except urllib.error.HTTPError as e:
                    left = "left to Massive (HTTP %s)" % e.code if asked else "refused here (HTTP %s)" % e.code
                rule = MS._installed["leave"]
                answered = all(isinstance(v, int) and v > 0 or v == "yes" for v in got.values())
                say("   %-30s handler %s | %s | a request with its own Authorization header: %s" % (
                    fn, cfg.get("handler"), ", ".join("%s %s" % kv for kv in got.items()), left))
                want_left = fn == "justhodl-daily-report-v3"
                check(cfg.get("handler") == "massive_door.lambda_handler" and cfg.get("update_handler") is True and MS._installed["done"] and answered
                      and door.lambda_handler({}, None) == "the engine's own handler"
                      and ((rule is MS.evidence_request and left.startswith("left to Massive")) if want_left else (rule is None and left == "ANSWERED")),
                      "%s: the door puts the stand-in in place, the warehouse answers all five, the event reaches the engine%s" % (
                          fn, "; its evidence request went to Massive and came back refused, untouched" if want_left else ""))
        finally:
            MS.uninstall()
            urllib.request.OpenerDirector.open = true_open
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
            if kept is None:
                sys.modules.pop("lambda_function", None)
            else:
                sys.modules["lambda_function"] = kept
        say("Massive was asked %d small questions; no function was invoked; nothing was written" % last["asked"])
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
