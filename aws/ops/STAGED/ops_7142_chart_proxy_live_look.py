#!/usr/bin/env python3
"""ops 7142 - the chart's proxy on the live site: what it answers and from whom. READ-ONLY, re-runnable.

  1. the Worker's routes asked directly: /quotes, /ohlc (five minutes, an hour, a day's forming tail), /poly/ref, /poly/tech
     - each with the source it names
  2. a real browser on justhodl.ai/chart.html: a stock is opened, the timeframe is changed to 5 minutes and to 1 hour and
     back, and the requests behind each change are recorded; pictures are taken
  3. which mode the answers show: Massive answering, or the stand-in (FMP)
Nothing is written anywhere.

main(rehearse=True) (ops 7145) asks the same things as a REHEARSAL: every request to the Worker carries the proof that
the caller holds FMP's key (sha256 of "massive-off:" + the key; the key is never sent, the proof is never printed), and
the Worker answers those requests - and only those - as if Massive were switched off.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(sorted(Path(__file__).resolve().parent.glob("ops_6846_*.py"))[0]))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
NAME = "ops_7142_chart_proxy_live_look"
BASE = "https://justhodl.ai"
PROXY = A.PROXY
VIEW = r"""() => { const v = window.jhGetView ? window.jhGetView() : {}; const d = window.lastBars || []; const b = d.length ? d[d.length - 1] : null;
  return { symbol: v.symbol || null, tf: v.tf || null, bars: d.length, last_time: b ? b.time : null, last_close: b ? b.close : null,
           step: d.length > 2 && typeof d[d.length - 1].time === 'number' ? d[d.length - 1].time - d[d.length - 2].time : null }; }"""


PROOF = {"q": ""}


def get(path):
    req = urllib.request.Request(PROXY + path + PROOF["q"], headers={"User-Agent": "jh-ops-probe/1.0", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return json.loads(resp.read()), resp.status, dict(resp.headers)
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read()), e.code, {}
        except Exception:                                    # noqa: BLE001
            return None, e.code, {}
    except Exception as e:                                   # noqa: BLE001
        return None, type(e).__name__, {}


def main(rehearse=False, name=NAME):
    from ops_report import report
    fails, shots = [], {}
    if rehearse:
        import boto3
        import hashlib
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        PROOF["q"] = "&rehearse=" + hashlib.sha256(("massive-off:" + key).encode()).hexdigest()
        del key
    with report(name) as r:
        def hide(text):
            text = str(text)
            return text.replace(PROOF["q"][10:], "***") if PROOF["q"] else text

        def say(text):
            r.log(hide(text)[:1700])

        def check(ok, text):
            (r.ok if ok else r.fail)(hide(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        stamp = int(time.time())
        r.heading("%s - the chart's proxy on the live site%s, %s (read-only)" % (name.split("_")[1], " - REHEARSAL: these requests are answered as if Massive were switched off" if rehearse else "", now.isoformat(timespec="minutes")))

        r.section("1. the Worker's routes, asked directly")
        stand_in = {}
        d, st, _h = get("/quotes?tickers=AAPL,MSFT,BRK.B,SPY&_=%d" % stamp)
        q = (d or {}).get("tickers") or {}
        say("/quotes: HTTP %s, %d names; AAPL %s" % (st, len(q), json.dumps(q.get("AAPL"))[:330]))
        check(len(q) == 4 and all((q[t].get("price") or 0) > 0 and (q[t].get("prevClose") or 0) > 0 for t in q), "every name asked carries a price and the close before: %s" % sorted(q))
        a = q.get("AAPL") or {}
        # FMP's quote stamps the trade and the update with the same second; Massive's plan carries no last trade at all
        stand_in["quotes"] = bool(a.get("lastTradeTs")) and a.get("lastTradeTs") == a.get("updatedTs")
        for label, path in (("5 minutes", "/ohlc?ticker=AAPL&span=minute&mult=5&days=6"), ("1 hour", "/ohlc?ticker=AAPL&span=hour&mult=1&days=31"),
                            ("1 minute", "/ohlc?ticker=MSFT&span=minute&mult=1&days=2"), ("a day (banked)", "/ohlc?ticker=AAPL&span=day&days=400"),
                            ("the forming tail", "/ohlc?ticker=AAPL&span=day&mult=1&tail=1")):
            d, st, h = get(path + "&_=%d" % stamp)
            bars = (d or {}).get("bars") or []
            src = (d or {}).get("source")
            say("/ohlc %s: HTTP %s, %d bars, source %r%s" % (label, st, len(bars), src, "; %s .. %s" % (
                datetime.fromtimestamp(bars[0]["time"], timezone.utc).isoformat(timespec="minutes"), datetime.fromtimestamp(bars[-1]["time"], timezone.utc).isoformat(timespec="minutes")) if bars else ""))
            if label in ("5 minutes", "1 hour", "1 minute"):
                check(st == 200 and len(bars) > 20, "/ohlc %s answers with bars" % label)
                stand_in["ohlc " + label] = "fmp" in str(src)
        d, st, _h = get("/poly/ref?ticker=AAPL&_=%d" % stamp)
        d = d or {}
        td = (d.get("tickerDetail") or {}).get("results") or {}
        say("/poly/ref: HTTP %s; name %r, market cap %s; dividends %d, splits %d, news %d, related %d; snapshot day close %s" % (
            st, td.get("name"), td.get("market_cap"), len((d.get("dividends") or {}).get("results") or []), len((d.get("splits") or {}).get("results") or []),
            len((d.get("news") or {}).get("results") or []), len((d.get("related") or {}).get("results") or []), (((d.get("snapshot") or {}).get("ticker") or {}).get("day") or {}).get("c")))
        check(st == 200 and td.get("name") and (d.get("dividends") or {}).get("results") and (d.get("news") or {}).get("results"), "the chart's panels have a name, dividends and news to show")
        stand_in["panels"] = bool((d.get("tickerDetail") or {}).get("stand_in"))
        d, st, _h = get("/poly/tech?ticker=AAPL&_=%d" % stamp)
        vals = lambda k: (((d or {}).get(k) or {}).get("results") or {}).get("values") or []          # noqa: E731
        say("/poly/tech: HTTP %s; RSI %s, SMA %s, EMA %s, MACD %s" % (st, [round(v["value"], 2) for v in vals("rsi")[:2]], [round(v["value"], 2) for v in vals("sma")[:2]],
                                                                     [round(v["value"], 2) for v in vals("ema")[:2]], [round(v["value"], 3) for v in vals("macd")[:2]]))
        check(st == 200 and vals("rsi") and vals("sma") and vals("macd"), "the indicators panel has its values")
        stand_in["indicators"] = bool(((d or {}).get("rsi") or {}).get("stand_in"))
        d, st, _h = get("/poly/short?ticker=AAPL&_=%d" % stamp)
        say("/poly/short: HTTP %s, %s rows (http %s)" % (st, len((d or {}).get("results") or []), (d or {}).get("http")))

        r.section("2. a real browser on the chart")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, device_scale_factor=1, user_agent="Mozilla/5.0 (X11; Linux x86_64) jh-ops-probe Chrome")
            page = ctx.new_page()
            errors, net = [], []
            page.on("pageerror", lambda e: errors.append(str(e)[:160]))

            def on_response(resp):
                url = resp.url
                if "workers.dev" not in url or not any(k in url for k in ("/ohlc", "/quotes", "/poly/")):
                    return
                n, src = 0, ""
                try:
                    body = resp.json()
                    n = len(body.get("bars") or body.get("tickers") or [])
                    src = str(body.get("source") or "")[:40]
                except Exception:                            # noqa: BLE001
                    pass
                net.append((url.split("workers.dev")[1].split("&_=")[0].split("&rehearse=")[0].split("?rehearse=")[0][:70], resp.status, n, src))
            page.on("response", on_response)
            if rehearse:
                def with_proof(route):
                    u = route.request.url
                    if any(k in u for k in ("/ohlc", "/quotes", "/poly/")) and "rehearse=" not in u:
                        route.continue_(url=u + ("&" if "?" in u else "?") + PROOF["q"][1:])
                    else:
                        route.continue_()
                page.route("**/*.workers.dev/**", with_proof)
            page.goto("%s/chart.html?nocache=%d" % (BASE, stamp), wait_until="domcontentloaded")
            page.wait_for_function("() => typeof window.jhGoSymbol === 'function' && typeof window.jhSetTf === 'function' && (window.lastBars || []).length > 0", timeout=90000)
            page.wait_for_timeout(6000)
            page.evaluate("() => window.jhGoSymbol('AAPL', 'chart')")
            page.wait_for_timeout(9000)
            v0 = page.evaluate(VIEW)
            say("opened AAPL: %s" % json.dumps(v0))
            shots["1-aapl-day"] = page.screenshot(type="jpeg", quality=45)
            seen = {}
            for tf in ("5m", "1h", v0.get("tf") or "1d"):
                del net[:]
                page.evaluate("(t) => window.jhSetTf(t)", tf)
                page.wait_for_timeout(11000)
                v = page.evaluate(VIEW)
                seen[tf] = v
                asked = [x for x in net if x[0].startswith("/ohlc")]
                say("timeframe %s: the chart holds %s bars of %s, %s s apart, newest %s at %s; requests: %s" % (
                    tf, v["bars"], v["symbol"], v["step"], v["last_close"], datetime.fromtimestamp(v["last_time"], timezone.utc).isoformat(timespec="minutes") if isinstance(v["last_time"], (int, float)) else v["last_time"],
                    asked[:4]))
                if tf in ("5m", "1h"):
                    shots["2-aapl-%s" % tf] = page.screenshot(type="jpeg", quality=45)
                    legend = page.evaluate("() => { const e = document.querySelector('#legend .leg-row[data-kind=vol]'); return e ? (e.textContent || '').replace(/\\s+/g, ' ').trim().slice(0, 60) : null; }")
                    say("   the chart's volume legend on %s: %r" % (tf, legend))
                    seen[tf]["volume"] = legend
                    stand_in["browser " + tf] = any("fmp" in x[3] for x in asked)
            check(seen["5m"]["bars"] > 50 and seen["5m"]["step"] == 300, "clicking 5m changed the chart to five-minute candles (%s bars, %s s apart)" % (seen["5m"]["bars"], seen["5m"]["step"]))
            check(seen["1h"]["bars"] > 20 and seen["1h"]["step"] in (3600, 1800), "clicking 1h changed the chart to hourly candles (%s bars, %s s apart)" % (seen["1h"]["bars"], seen["1h"]["step"]))
            check(all(seen[tf].get("volume") and "Unavailable" not in seen[tf]["volume"] for tf in ("5m", "1h")), "the chart shows volume on both timeframes: %s" % {tf: seen[tf].get("volume") for tf in ("5m", "1h")})
            ages = {tf: round((time.time() - float(seen[tf].get("last_time") or 0)) / 86400, 1) for tf in ("5m", "1h")}
            check(all(a < 6 for a in ages.values()), "the newest candle of each timeframe is days old, not months: %s" % ages)
            quotes = [x for x in net if x[0].startswith("/quotes")]
            say("quote requests seen while the chart was open: %s" % quotes[:3])
            say("page errors: %s" % errors[:3])
            ctx.close()
            browser.close()

        r.section("3. who is answering")
        say("answered by the stand-in (FMP): %s" % json.dumps(stand_in))
        mode = "the stand-in (FMP) answers: Massive is switched off or refusing" if stand_in.get("ohlc 5 minutes") and stand_in.get("quotes") else \
               "Massive answers; the stand-in waits for a refusal" if not any(stand_in.values()) else "mixed: see the lines above"
        say("MODE AS SEEN: %s" % mode)
        for k in sorted(shots):
            b64 = base64.b64encode(shots[k]).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(shots[k])))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        if rehearse:
            check(all(stand_in.get(k) for k in ("quotes", "ohlc 5 minutes", "ohlc 1 hour", "ohlc 1 minute", "panels", "indicators", "browser 5m", "browser 1h")),
                  "in the rehearsal every answer came from the stand-in: %s" % json.dumps(stand_in))
        r.kv(failed_checks=len(fails), shots=len(shots), stand_in=sum(1 for v in stand_in.values() if v), massive=sum(1 for v in stand_in.values() if not v))
        if fails:
            raise SystemExit(1)
        r.ok("looked")


if __name__ == "__main__":
    main()
