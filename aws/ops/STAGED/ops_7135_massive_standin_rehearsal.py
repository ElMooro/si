#!/usr/bin/env python3
"""ops 7135 - massive_standin (the warehouse answers when Massive will not): rehearsal on the runner, before the fleet deploy.
READ-ONLY: the stand-in's own code runs here against the real warehouse; no function is invoked, nothing is written.
Massive is asked the same requests (spaced out) so the two answers can be laid side by side.

  1. daily bars of stocks and funds: the stand-in against Massive, request for request
  2. currencies and indexes; coins and crosses the price bank does not keep
  3. the whole-market file and the stock snapshot
  4. the door itself: Massive answering (nothing changes), Massive switched off (never asked), another host (untouched)
  5. three engines' own fetching code with Massive switched off
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import importlib.util
import json
import os
import re
import statistics
import sys
import time
import types
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7135_massive_standin_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
STOCKS = ("AAPL MSFT NVDA TSLA AMZN GOOGL META JPM XOM SPY QQQ IWM TLT HYG GLD IBIT SMCI PLTR COIN GME RDDT ARM BRK.B F T KO NKE CMG WMT SOFI").split()
PAIRS = "EURUSD USDJPY GBPUSD USDMXN USDBRL USDCNH AUDUSD USDCHF AUDJPY EURJPY".split()
COINS = "BTCUSD ETHUSD SOLUSD".split()
INDEXES = "NDX COMP SPX VIX".split()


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
        r.heading("7135 - the warehouse answering in Massive's place: rehearsal (read-only), %s" % now.isoformat(timespec="minutes"))
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        true_open = urllib.request.OpenerDirector.open
        last = {"at": 0.0}

        def massive(url, tries=2):
            for n in range(tries):
                wait = 0.7 - (time.time() - last["at"])
                if wait > 0:
                    time.sleep(wait)
                last["at"] = time.time()
                req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with true_open(urllib.request.build_opener(), req, None, 25) as resp:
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

        r.section("1. daily bars of stocks and funds")
        a, b = (now - timedelta(days=90)).date().isoformat(), now.date().isoformat()
        stats, took, limited = [], [], 0
        for t in STOCKS:
            url = "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (t, a, b)
            o, ms_ = ours(url)
            took.append(ms_)
            m, why = massive(url)
            if why:
                limited += 1 if "429" in why else 0
                say("%s: Massive %s; the stand-in %s" % (t, why, "%d bars to %s" % (len(o["results"]), o["stand_in"]["newest"]) if o else "no answer"))
                continue
            if not o:
                say("%s: the stand-in has no answer; Massive %d bars" % (t, len(m.get("results") or [])))
                stats.append((t, 0, 0, 0, 0))
                continue
            mr = {x["t"]: x for x in m.get("results") or []}
            orr = {x["t"]: x for x in o["results"]}
            both = sorted(set(mr) & set(orr))
            close = sum(1 for k in both if abs(orr[k]["c"] / mr[k]["c"] - 1) <= 0.001)
            ohl = sum(1 for k in both if all(orr[k].get(f) and abs(orr[k][f] / mr[k][f] - 1) <= 0.002 for f in ("o", "h", "l")))
            stats.append((t, len(mr), len(orr), len(both), close, ohl, len(set(orr) - set(mr)), len(set(mr) - set(orr))))
        full = [s for s in stats if len(s) == 8]
        for s in full:
            if s[3] < s[1] or s[4] < 0.98 * max(1, s[3]):
                say("%s: Massive %d bars, the stand-in %d, the same stamp on %d (close within 0.1%% on %d, open/high/low within 0.2%% on %d); only the stand-in %d, only Massive %d" % s)
        if full:
            say("%d names measured (%d not measured: Massive answered too many requests): every bar Massive gave has a stand-in bar on the SAME stamp for %d names; close within 0.1%% on a median %.1f%% of bars (worst %.1f%%)"
                % (len(full), limited, sum(1 for s in full if s[3] == s[1]), statistics.median(100.0 * s[4] / max(1, s[3]) for s in full), min(100.0 * s[4] / max(1, s[3]) for s in full)))
            say("bars only the stand-in has (the day still forming, or a day Massive has not written yet): %d names; a stand-in answer took a median %.0f ms (slowest %.0f ms)"
                % (sum(1 for s in full if s[6]), statistics.median(took), max(took)))
            check(sum(1 for s in full if s[3] >= s[1] - 1) >= 0.95 * len(full), "nearly every name has a stand-in bar on each of Massive's stamps")
            check(statistics.median(100.0 * s[4] / max(1, s[3]) for s in full) >= 99.0, "closes agree within 0.1% on 99% of bars or more (median over names)")
        no_answer = [s[0] for s in stats if len(s) != 8]
        say("no stand-in answer: %s" % no_answer)
        for t in ("AAPL", "SPY"):
            for label, url in (("previous close", "https://api.polygon.io/v2/aggs/ticker/%s/prev?adjusted=true" % t),
                               ("newest 5 first", "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=desc&limit=5" % (t, a, b))):
                o, _ms = ours(url)
                m, why = massive(url)
                mm = [(x["t"], x["c"]) for x in (m or {}).get("results") or []]
                oo = [(x["t"], x["c"]) for x in (o or {}).get("results") or []]
                same = bool(mm) and len(mm) == len(oo) and all(x[0] == y[0] and abs(x[1] / y[1] - 1) <= 0.002 for x, y in zip(mm, oo))
                say("%s %s: Massive %s | the stand-in %s%s" % (t, label, mm[:5] if not why else why, oo[:5], "" if same or why else "   (differs - see the note on the day still forming)"))

        r.section("2. currencies, indexes, coins")
        for group, pre, names in (("pair", "C:", PAIRS), ("index", "I:", INDEXES), ("coin", "X:", COINS)):
            for sym in names:
                url = "https://api.polygon.io/v2/aggs/ticker/%s%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (pre, sym, a, b)
                o, _ms = ours(url)
                m, why = massive(url)
                if not o:
                    say("%s%s: the stand-in has NO answer (the price bank does not keep it); Massive %s" % (pre, sym, why or "%d bars" % len(m.get("results") or [])))
                    continue
                if why:
                    say("%s%s: the stand-in %d bars to %s; Massive %s" % (pre, sym, len(o["results"]), o["stand_in"]["newest"], why))
                    continue
                mr = {x["t"]: x for x in m.get("results") or []}
                orr = {x["t"]: x for x in o["results"]}
                both = sorted(set(mr) & set(orr))
                close = sum(1 for k in both if abs(orr[k]["c"] / mr[k]["c"] - 1) <= 0.005)
                say("%s%s: Massive %d bars, the stand-in %d, the same stamp on %d; close within 0.5%% on %d" % (pre, sym, len(mr), len(orr), len(both), close))

        r.section("3. the whole-market file and the stock snapshot")
        day = MS._last_completed_session(now)
        for back in range(0, 5):
            d = (day - timedelta(days=back)).isoformat()
            o, ms_ = ours("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % d)
            if o:
                say("the session of %s: the warehouse's file answers with %d names in %.0f ms%s" % (d, len(o.get("results") or []), ms_, " (a stand-in session)" if o.get("stand_in") else ""))
                check(len(o.get("results") or []) > 8000, "it is a whole market")
                break
            say("the session of %s: no file in the warehouse yet" % d)
        o, ms_ = ours("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/AAPL")
        m, why = massive("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers/AAPL")
        if o:
            say("AAPL snapshot - the stand-in: %s" % json.dumps(o["ticker"])[:420])
        if m:
            t = m.get("ticker") or {}
            say("AAPL snapshot - Massive: day %s prevDay close %s change %s%% (fields %s)" % (json.dumps(t.get("day")), (t.get("prevDay") or {}).get("c"), t.get("todaysChangePerc"), sorted(t)))
        else:
            say("AAPL snapshot - Massive: %s" % why)
        check(bool(o) and "prevDay" in o["ticker"] and o["ticker"]["day"].get("c"), "the stand-in snapshot carries the day's bar and the session before")
        o, ms_ = ours("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers")
        say("every ticker: %s names in %.0f ms" % (o and o["count"], ms_))
        o, ms_ = ours("https://api.polygon.io/v2/snapshot/locale/us/markets/stocks/gainers")
        say("gainers: %s" % (o and [(t["ticker"], t["todaysChangePerc"]) for t in o["tickers"][:6]]))
        o, _ms = ours("https://api.polygon.io/v3/snapshot/options/SPY?limit=250")
        say("an option chain: %s" % ("answered" if o else "no answer - no chain is kept (the options bank has no permitted source yet)"))

        r.section("4. the door itself")
        os.environ.pop("MASSIVE_STANDIN_MODE", None)
        MS._switch.update(at=0.0, mode="auto")
        say("the switch object today: %r (none = auto)" % (MS._raw(MS.SWITCH_KEY) or b"")[:80])
        PB.install()
        try:
            check(urllib.request.OpenerDirector.open is MS._open and urllib.request.urlopen is PB._urlopen, "the shim's install() puts both doors in place")
            url = "https://api.polygon.io/v2/aggs/ticker/AAPL/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000&apiKey=%s" % (a, b, key)
            time.sleep(1)
            try:
                with urllib.request.build_opener().open(url, timeout=25) as resp:
                    d = json.loads(resp.read())
                    check("stand_in" not in d and resp.headers.get("X-JH-Source") is None and d.get("results"), "auto: Massive answered and its own answer came through untouched (%d bars)" % len(d.get("results") or []))
            except urllib.error.HTTPError as e:
                say("auto: Massive said HTTP %s here (too many requests is passed on, as it should be)" % e.code)
            os.environ["MASSIVE_STANDIN_MODE"] = "off"
            before = MS.STATS["stood_in"]
            with urllib.request.build_opener().open(url, timeout=25) as resp:
                d = json.loads(resp.read())
                check(d.get("stand_in") and resp.headers.get("X-JH-Source") == "warehouse-stand-in" and key not in resp.geturl(), "off: the same request is answered by the warehouse (%s), the key is not in the answer's address" % d["stand_in"]["source"])
            with urllib.request.urlopen(url, timeout=25) as resp:
                d = json.loads(resp.read())
                say("off, through urlopen: %d bars from %s" % (len(d.get("results") or []), (d.get("stand_in") or {}).get("source") or resp.headers.get("X-JH-Source")))
            try:
                urllib.request.build_opener().open("https://api.polygon.io/v2/reference/news?ticker=AAPL&limit=1&apiKey=" + key, timeout=25)
                check(False, "off: a request the warehouse cannot answer was answered")
            except urllib.error.HTTPError as e:
                check(e.code == 403 and key not in str(e.url) and key not in str(e), "off: a request the warehouse cannot answer is refused as a closed account refuses (HTTP %s), without the key" % e.code)
            with urllib.request.build_opener().open(urllib.request.Request("https://api.github.com/zen", headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=20) as resp:
                check(resp.status == 200 and resp.headers.get("X-JH-Source") is None, "another host is untouched")
            say("stand-in answers in this section: %d" % (MS.STATS["stood_in"] - before))

            r.section("5. engines' own fetching code with Massive switched off")

            def load(engine, module):
                src = ROOT / "aws" / "lambdas" / engine / "source"
                sys.path.insert(0, str(src))
                try:
                    spec = importlib.util.spec_from_file_location("%s_%s" % (engine.replace("-", "_"), module), src / (module + ".py"))
                    mod = importlib.util.module_from_spec(spec)
                    spec.loader.exec_module(mod)
                    return mod
                finally:
                    sys.path.remove(str(src))
            sys.modules.setdefault("chain_guard", types.SimpleNamespace(begin=lambda event, context=None: 0))
            try:
                ip = load("justhodl-implied-prob", "legacy_implied_prob")
                spot = ip.get_spot_price("SPY")
                check(isinstance(spot, (int, float)) and spot > 100, "the implied-move engine's own get_spot_price('SPY') -> %s (from the stand-in snapshot)" % spot)
            except Exception as e:                           # noqa: BLE001
                check(False, "implied-prob: %s" % type(e).__name__)
            try:
                rm = load("justhodl-risk-regime", "regime_model")
                sys.modules["regime_model"] = rm
                rs = load("justhodl-risk-regime", "regime_store")

                class NoBucket:
                    def put_object(self, **kw):
                        return {}

                    def get_object(self, **kw):
                        raise KeyError("not kept in the rehearsal")

                    def head_object(self, **kw):
                        raise KeyError("not kept in the rehearsal")
                col = rs.Collector(NoBucket(), "rehearsal", "", key)
                real_immutable = rs.immutable
                rs.immutable = lambda *a_, **k_: None
                try:
                    doc = col.fetch("previous:SPY", "https://api.massive.com/v2/aggs/ticker/SPY/prev?adjusted=true", "massive")
                    fx = col.fetch("fx:AUDJPY", "https://api.massive.com/v2/aggs/ticker/C:AUDJPY/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50000" % ((now - timedelta(days=65)).date(), (now - timedelta(days=1)).date()), "massive")
                    eur = col.fetch("fx:EURUSD", "https://api.massive.com/v2/aggs/ticker/C:EURUSD/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50000" % ((now - timedelta(days=65)).date(), (now - timedelta(days=1)).date()), "massive")
                finally:
                    rs.immutable = real_immutable
                res = (doc or {}).get("results") or []
                okp = bool(doc) and doc.get("ticker") == "SPY" and len(res) == 1 and doc.get("adjusted") is True and 0 <= (now - datetime.fromtimestamp(res[0]["t"] / 1000, timezone.utc)).days <= 7
                check(okp, "the regime engine's own collector took the stand-in's previous close of SPY and it passes that engine's rules (one row, adjusted, fresh): %s" % (res[:1],))
                say("the same collector: C:AUDJPY %s; C:EURUSD %s" % ("%d bars" % len(fx["results"]) if fx else "unavailable (a cross the price bank does not keep - the coins-and-crosses bank is next)",
                                                                   "%d bars" % len(eur["results"]) if eur else "unavailable"))
            except Exception as e:                           # noqa: BLE001
                check(False, "risk-regime: %s %s" % (type(e).__name__, clean(e)[:200]))
            try:
                oc = load("justhodl-opex-calendar", "lambda_function")
                got = oc.fetch_polygon_options("SPY", (now + timedelta(days=17)).date().isoformat())
                say("the expiry calendar's own option fetch with Massive off: %s (no chain kept -> it reports none, as with a closed account)" % (len(got) if got is not None else None))
            except Exception as e:                           # noqa: BLE001
                say("opex-calendar: %s" % type(e).__name__)
        finally:
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
            PB.uninstall()
        check(urllib.request.OpenerDirector.open is true_open, "the doors are taken down again")
        MS.print_stats()
        say("counts: %s" % json.dumps(MS.STATS))
        r.kv(failed_checks=len(fails), stood_in=MS.STATS["stood_in"], no_answer=MS.STATS["no_answer"], errors=MS.STATS["errors"])
        if fails:
            raise SystemExit(1)
        r.ok("the rehearsal is clean")


if __name__ == "__main__":
    main()
