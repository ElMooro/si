#!/usr/bin/env python3
"""ops 7176 - REHEARSAL of stand-in 1.3.0's news answer and of the secretary engine's door, on the runner, against the
live bucket and against Massive's own news while Massive still answers.

READ-ONLY.  No function is invoked, nothing is written, no switch is set.  Massive is asked seven small questions
(key from SSM, sent as a header); the stand-in reads the bucket only (the FMP bank's news day files).

  1. the newest news: ours beside Massive's - a day at a time, the same articles?, how fresh
  2. the narrative tracker's own walk (30 days, 200 a page, up to 30 pages) on the stand-in alone
  3. one ticker's news, the way the stock analyzer and the secretary ask
  4. the secretary engine's door with Massive switched off for this process only
"""
from collections import Counter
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
NAME = "ops_7176_news_rung_and_secretary_door_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
TICKERS = ["AAPL", "NVDA", "KO", "PLTR", "HIMS", "ZZZZ"]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def norm(title):
    return re.sub(r"[^a-z0-9]+", " ", str(title or "").lower()).strip()[:90]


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
        r.heading("7176 - stand-in %s: the news answer and the secretary's door (read-only), %s" % (MS.VERSION, now.isoformat(timespec="minutes")))
        check(MS.VERSION == "1.3.0", "the module on the runner is stand-in %s" % MS.VERSION)
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        true_open = urllib.request.OpenerDirector.open
        base = "https://api.polygon.io/v2/reference/news"
        asked = {"massive": 0}

        def massive(url):
            time.sleep(1.3)
            asked["massive"] += 1
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with true_open(urllib.request.build_opener(), req, None, 40) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:  # noqa: BLE001
                return None, type(e).__name__

        def ours(url):
            raw = MS.stand_in(url, datetime.now(timezone.utc))
            return json.loads(raw) if raw else None

        # ------------------------------------------------------------------ 1. the newest news
        r.section("1. the newest news, ours beside Massive's")
        t0 = time.time()
        mine = ours(base + "?limit=1000&order=desc&sort=published_utc")
        took = time.time() - t0
        theirs, err = massive(base + "?limit=1000&order=desc&sort=published_utc")
        if check(mine is not None and not err, "both answered (ours in %.1f s; Massive: %s)" % (took, err or "200")):
            M, T = mine["results"], theirs["results"]
            say("   ours: %d articles %s .. %s (the bank's newest day: %s, days read %s); Massive: %d articles %s .. %s" % (
                len(M), M[-1]["published_utc"] if M else None, M[0]["published_utc"] if M else None, mine["stand_in"].get("newest_day_kept"),
                mine["stand_in"].get("days_read"), len(T), T[-1]["published_utc"], T[0]["published_utc"]))
            dm, dt = Counter(a["published_utc"][:10] for a in M), Counter(a["published_utc"][:10] for a in T)
            say("   a day, ours / Massive's: %s" % {d: "%d/%d" % (dm.get(d, 0), dt.get(d, 0)) for d in sorted(set(dm) | set(dt))[-8:]})
            pm, pt = Counter(a["publisher"]["name"] for a in M), Counter((a.get("publisher") or {}).get("name") for a in T)
            say("   publishers, ours: %s | Massive's: %s" % (dict(pm), dict(pt.most_common(4))))
            lo, hi = max(M[-1]["published_utc"], T[-1]["published_utc"]) if M else "", min(M[0]["published_utc"], T[0]["published_utc"]) if M else ""
            full = "%s .. %s" % (lo, hi)                               # the stretch both answers cover
            pad = lambda stamp, hours: (datetime.strptime(stamp[:19], "%Y-%m-%dT%H:%M:%S") + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")      # noqa: E731
            tt = {norm(a["title"]) for a in T if lo and pad(lo, 3) <= a["published_utc"] <= pad(hi, -3)}       # FMP stamps some publishers two hours late
            tm = {norm(a["title"]) for a in M}
            share = len(tm & tt) / max(1, len(tt))
            say("   in %s: Massive's %d articles, the same title in ours %d (%.0f%% of Massive's)" % (full, len(tt), len(tm & tt), 100 * share))
            nt = sorted(len(a["tickers"]) for a in M)
            say("   tickers an article, ours: median %d, none on %d of %d; Massive's median %d" % (
                nt[len(nt) // 2] if nt else 0, sum(1 for x in nt if x == 0), len(nt), sorted(len(a.get("tickers") or []) for a in T)[len(T) // 2]))
            lag = (datetime.strptime(T[0]["published_utc"][:19], "%Y-%m-%dT%H:%M:%S") - datetime.strptime(M[0]["published_utc"][:19], "%Y-%m-%dT%H:%M:%S")).total_seconds() / 3600 if M else None
            say("   our newest article is %.1f hours older than Massive's newest (the bank writes a day's file once, late in the evening UTC)" % lag)
            check(len(M) >= 300 and set(pm) <= {"Zacks Investment Research", "The Motley Fool", "GlobeNewswire Inc."} and len(tt) >= 50 and share >= 0.4 and lag is not None and lag <= 48
                  and all(a["tickers"] for a in M),
                  "the stand-in gives Massive's three publishers, every article with a ticker, at least four in ten of Massive's own articles in the stretch both cover, no more than two days behind")
            keys = set(M[0]) if M else set()
            check({"id", "publisher", "title", "published_utc", "article_url", "tickers", "description", "keywords", "insights"} <= keys,
                  "an article carries the fields the four engines read: %s" % sorted(keys))

        # ------------------------------------------------------------------ 2. the tracker's walk
        r.section("2. the narrative tracker's own walk on the stand-in (30 days, 200 a page, up to 30 pages)")
        MS._news_cache.clear()
        t0 = time.time()
        url = base + "?limit=200&order=desc&sort=published_utc&published_utc.gte=" + (now - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        pages, arts = 0, []
        while url and pages < 30:
            d = ours(url)
            if d is None:
                break
            pages += 1
            arts += d["results"]
            url = d.get("next_url")
        took = time.time() - t0
        per = Counter(a["published_utc"][:10] for a in arts)
        say("   %d pages, %d articles in %.1f s; %s .. %s; days with news %d; a day: median %d; more pages left: %s" % (
            pages, len(arts), took, arts[-1]["published_utc"] if arts else None, arts[0]["published_utc"] if arts else None, len(per),
            sorted(per.values())[len(per) // 2] if per else 0, bool(url)))
        say("   days of the last 30 with no article: %s" % [d for d in ((now - timedelta(days=i)).date().isoformat() for i in range(1, 30)) if d not in per][:14])
        check(pages >= 5 and len({a["id"] for a in arts}) == len(arts) and arts == sorted(arts, key=lambda a: (a["published_utc"], a["id"]), reverse=True) and took < 120,
              "the walk pages through without a repeat, newest first, in %.0f s" % took)

        # ------------------------------------------------------------------ 3. one ticker
        r.section("3. one ticker's news")
        for t in TICKERS:
            q = "?ticker=%s&limit=8&order=desc&sort=published_utc" % t
            t0 = time.time()
            mine = ours(base + q)
            took = time.time() - t0
            theirs, err = massive(base + q) if t in ("AAPL", "KO", "HIMS", "ZZZZ") else (None, "not asked")
            say("   %-5s ours: %s articles, newest %s (%.1f s) | Massive: %s" % (
                t, len(mine["results"]) if mine else "no answer", mine["results"][0]["published_utc"] if mine and mine["results"] else None, took,
                err or "%d, newest %s" % (len(theirs.get("results") or []), (theirs.get("results") or [{}])[0].get("published_utc"))))
            if mine and mine["results"]:
                check(all(t in a["tickers"] for a in mine["results"]), "%s: every article names the ticker" % t)
        z = ours(base + "?ticker=ZZZZ&limit=8")
        check(z is not None and z["results"] == [] and z["status"] == "OK", "a ticker with no news is an empty answer, not a refusal")

        # ------------------------------------------------------------------ 4. the secretary's door
        r.section("4. the secretary engine's door, with Massive switched off for this process only")
        os.environ["MASSIVE_STANDIN_MODE"] = "off"
        MS._switch.update(at=0.0, mode="auto")
        went = []

        def no_network(self, fullurl, data=None, timeout=None):
            u = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else str(fullurl)
            went.append(u)
            raise urllib.error.HTTPError(clean(u), 403, "closed account (rehearsal)", None, io.BytesIO(b"{}"))

        kept = sys.modules.get("lambda_function")
        fn = "justhodl-financial-secretary"
        try:
            MS.uninstall()
            urllib.request.OpenerDirector.open = no_network
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            engine = types.ModuleType("lambda_function")
            engine.lambda_handler = lambda event, context: "the engine's own handler"
            sys.modules["lambda_function"] = engine
            spec = importlib.util.spec_from_file_location("massive_door_secretary", str(ROOT / "aws" / "lambdas" / fn / "source" / "massive_door.py"))
            door = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(door)
            cfg = json.loads((ROOT / "aws" / "lambdas" / fn / "config.json").read_text())
            got = {}
            api = "https://api.polygon.io"
            for label, u in (("the newest 15 news", api + "/v2/reference/news?limit=15&apiKey=K"), ("AAPL's news", api + "/v2/reference/news?limit=15&apiKey=K&ticker=AAPL"),
                             ("snapshots of three", api + "/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,NVDA&apiKey=K"),
                             ("one snapshot", api + "/v2/snapshot/locale/us/markets/stocks/tickers/AAPL?apiKey=K"),
                             ("sixty days of bars", api + "/v2/aggs/ticker/AAPL/range/1/day/%s/%s?adjusted=true&sort=asc&apiKey=K" % ((now - timedelta(days=60)).date().isoformat(), now.date().isoformat()))):
                try:
                    with urllib.request.urlopen(u, timeout=60) as resp:
                        d = json.loads(resp.read())
                    res = d.get("results") if "results" in d else d.get("tickers")
                    got[label] = len(res) if isinstance(res, list) else ("yes" if (res or d.get("ticker")) else "empty")
                except urllib.error.HTTPError as e:
                    got[label] = "HTTP %s" % e.code
            say("   handler %s | %s | Massive asked %d times" % (cfg.get("handler"), ", ".join("%s: %s" % kv for kv in got.items()), len(went)))
            check(cfg.get("handler") == "massive_door.lambda_handler" and cfg.get("update_handler") is True and MS._installed["done"] and not went
                  and all((isinstance(v, int) and v > 0) or v == "yes" for v in got.values()) and door.lambda_handler({}, None) == "the engine's own handler",
                  "the door puts the stand-in in place, the warehouse answers all five without Massive, the event reaches the engine")
        finally:
            MS.uninstall()
            urllib.request.OpenerDirector.open = true_open
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
            if kept is None:
                sys.modules.pop("lambda_function", None)
            else:
                sys.modules["lambda_function"] = kept
        say("Massive was asked %d small questions; no function was invoked; nothing was written" % asked["massive"])
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
