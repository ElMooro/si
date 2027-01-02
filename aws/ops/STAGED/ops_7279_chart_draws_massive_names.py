#!/usr/bin/env python3
"""ops 7279 - which of Massive's names the chart draws. READ ONLY, re-runnable.

The symbol search offers every name of five of Massive's lists (stocks, otc, indices, crypto, fx - the symbol
directory builds them in at every build). The day Massive ends, which of those can the chart still draw?

  1. the directory's instruments by market, and a spread of each market's names (the well-known ones first)
  2. a real browser on justhodl.ai/chart.html: each sampled name is opened as the search opens it
     (window.jhGoSymbol) - did candles come, how many, how old is the newest, who answered
  3. the chart proxy's daily bars asked directly for a larger spread of OTC names and a few stocks
  4. what the warehouse keeps for a name of each kind (the FMP price bank, the coin bank), and FMP's own lists
Nothing is written. No function is invoked.

main(rehearse=True) (ops 7280) is the same look as a REHEARSAL: every request to the chart's proxy carries the proof
that the caller holds FMP's key (sha256 of "massive-off:" + the key; the key is never sent, the proof never printed),
and the proxy answers those requests - and only those - as if Massive were switched off.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
_spec = importlib.util.spec_from_file_location("ops6846", str(sorted(Path(__file__).resolve().parent.glob("ops_6846_*.py"))[0]))
A = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(A)
NAME = "ops_7279_chart_draws_massive_names"
BASE, PROXY, BUCKET = "https://justhodl.ai", A.PROXY, "justhodl-dashboard-live"
PAGE_N, ROUTE_OTC, BUDGET_S = 22, 110, 520
ANCHORS = {"crypto": ["X:BTCUSD", "X:ETHUSD", "X:SOLUSD", "X:DOGEUSD", "X:XRPUSD", "X:TRXUSD"],
           "fx": ["C:EURUSD", "C:USDJPY", "C:GBPUSD", "C:AUDJPY", "C:USDMXN", "C:EURCHF"],
           "indices": ["I:SPX", "I:NDX", "I:DJI", "I:VIX", "I:RUT", "I:COMP"],
           "otc": ["NSRGY", "RHHBY", "TCEHY", "BYDDY", "NTDOY", "SFTBY"],
           "stocks": ["AAPL", "SPY", "BRK.B"]}
PROOF = {"q": ""}
GO = r"""(s) => { const t = document.getElementById('toast'); if (t) t.textContent = ''; try { window.jhGoSymbol(s, 'chart'); } catch (e) { return String(e && e.message || e).slice(0, 120); } return null; }"""
STATE = r"""() => { const v = window.jhGetView ? window.jhGetView() : {}; const d = window.lastBars || []; const b = d.length ? d[d.length - 1] : null, a = d.length ? d[0] : null;
  const t = document.getElementById('toast');
  return { symbol: v.symbol || null, active: window.jhActive || null, bars: d.length, first_time: a ? a.time : null, last_time: b ? b.time : null, last_close: b ? b.close : null,
           source: String(window.lastSource || '').slice(0, 70), toast: t ? String(t.textContent || '').slice(0, 90) : '' }; }"""


def spread(names, n):
    names = sorted(names)
    if len(names) <= n:
        return names
    return [names[int(i * (len(names) - 1) / (n - 1))] for i in range(n)]


def main(rehearse=False, name=NAME):
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    if rehearse:
        import hashlib
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        PROOF["q"] = "rehearse=" + hashlib.sha256(("massive-off:" + key).encode()).hexdigest()
        del key
    started = time.time()
    with report(name) as r:
        def hide(text):
            text = str(text)
            if PROOF["q"]:
                text = text.replace(PROOF["q"][9:], "***")
            return re.sub(r"(api_?key=|apikey=|token=|rehearse=)[^&\s\"']*", r"\1***", text).replace("\n", " ")

        def say(text):
            r.log(hide(text)[:1700])

        now = datetime.now(timezone.utc)
        r.heading("%s - which of Massive's names the chart draws%s, %s UTC (read only)" % (
            name.split("_")[1], " - REHEARSAL: the chart's proxy answers these requests as if Massive were switched off" if rehearse else " - as the site is today", now.strftime("%Y-%m-%d %H:%M")))

        r.section("1. the directory's instruments")
        raw = s3.get_object(Bucket=BUCKET, Key="data/symdir/instruments.json.gz")
        body = raw["Body"].read()
        doc = json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
        rows = doc if isinstance(doc, list) else (doc.get("instruments") or doc.get("rows") or doc.get("results") or [])
        by = {}
        for x in rows:
            if isinstance(x, dict):
                tk, mkt = x.get("symbol") or x.get("ticker") or x.get("id"), x.get("market") or x.get("mkt")
            else:
                tk, mkt = (x[0], x[4]) if isinstance(x, (list, tuple)) and len(x) >= 5 else (None, None)
            if tk and mkt:
                by.setdefault(str(mkt), []).append(str(tk))
        say("data/symdir/instruments.json.gz written %s UTC: %d instruments; by market %s; a row: %s" % (
            raw["LastModified"].strftime("%m-%d %H:%M"), len(rows), {k: len(v) for k, v in sorted(by.items())}, json.dumps(rows[0])[:160] if rows else None))
        tape = set()
        try:
            src = (ROOT / "jh-chart-engine.js").read_text(encoding="utf-8", errors="replace")
            m = re.search(r'var CRYPTO_TAPE="([^"]+)"', src)
            tape = set((m.group(1) if m else "").split())
        except Exception:  # noqa: BLE001
            pass
        coins = by.get("crypto", [])
        usd = [t for t in coins if re.fullmatch(r"X:[A-Z0-9]{1,10}USD", t)]
        say("coins: %d in the list, %d quoted in dollars, %d of those on the chart's own coin tape (%d coins the chart keeps a bank of)" % (
            len(coins), len(usd), sum(1 for t in usd if t[2:-3] in tape), len(tape)))
        sample = {}
        for mkt in ("crypto", "fx", "indices", "otc"):
            names = by.get(mkt, [])
            anchors = [a for a in ANCHORS[mkt] if a in names]
            rest = [t for t in spread([t for t in names if t not in anchors], max(0, PAGE_N - len(anchors)))]
            sample[mkt] = anchors + rest
        sample["stocks"] = [a for a in ANCHORS["stocks"] if a in by.get("stocks", ANCHORS["stocks"])]

        r.section("2. a real browser on the chart: each name opened as the search opens it")
        results = {}
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, device_scale_factor=1, user_agent="Mozilla/5.0 (X11; Linux x86_64) jh-ops-probe Chrome")
            page = ctx.new_page()
            net = []

            def on_response(resp):
                url = resp.url
                if "workers.dev" not in url:
                    return
                path = url.split("workers.dev")[1].split("?")[0][:40]
                if path.startswith("/data/") or path in ("/stream",):
                    return
                src = ""
                try:
                    if any(k in path for k in ("/ohlc", "/series", "/klines", "/quote")):
                        b = resp.json()
                        src = str(b.get("source") or "")[:44] + (" %d bars" % len(b.get("bars") or []) if isinstance(b.get("bars"), list) else "")
                except Exception:  # noqa: BLE001
                    pass
                net.append((path, resp.status, src))
            page.on("response", on_response)
            if rehearse:
                def with_proof(route):
                    u = route.request.url
                    if "rehearse=" not in u and not u.split("workers.dev")[-1].startswith("/data/"):
                        route.continue_(url=u + ("&" if "?" in u else "?") + PROOF["q"])
                    else:
                        route.continue_()
                page.route("**/*.workers.dev/**", with_proof)
            page.goto("%s/chart.html?nocache=%d" % (BASE, int(time.time())), wait_until="domcontentloaded")
            page.wait_for_function("() => typeof window.jhGoSymbol === 'function' && (window.lastBars || []).length > 0", timeout=90000)
            page.wait_for_timeout(5000)
            prev = page.evaluate(STATE)
            for mkt in ("stocks", "crypto", "fx", "indices", "otc"):
                results[mkt] = []
                for sym in sample[mkt]:
                    if time.time() - started > BUDGET_S:
                        results[mkt].append((sym, None, "not reached: the run's time was up", ""))
                        continue
                    del net[:]
                    threw = page.evaluate(GO, sym)
                    st, drawn = prev, False
                    for _ in range(26):
                        page.wait_for_timeout(450)
                        st = page.evaluate(STATE)
                        changed = (st["bars"], st["first_time"], st["last_time"], st["last_close"]) != (prev["bars"], prev["first_time"], prev["last_time"], prev["last_close"])
                        if changed and st["bars"] > 0:
                            page.wait_for_timeout(500)
                            st = page.evaluate(STATE)
                            drawn = True
                            break
                        if st["toast"].startswith("No bars") or st["toast"].startswith("CFTC"):
                            break
                    age = None
                    if drawn and isinstance(st["last_time"], (int, float)):
                        age = round((time.time() - st["last_time"]) / 86400, 1)
                    asked = sorted({"%s%s" % (x[0], (" [" + x[2] + "]") if x[2] else "") for x in net})[:4]
                    note = ("%d candles, newest %s days old, source %r, shown as %s" % (st["bars"], age, st["source"], st["symbol"])) if drawn else ("NOT DRAWN: %s%s" % (st["toast"] or "no change in 12 s", ("; threw " + threw) if threw else ""))
                    results[mkt].append((sym, bool(drawn and st["bars"] >= 20 and age is not None and age <= 12), note, "; ".join(asked)))
                    if drawn:
                        prev = st
                ok = [x for x in results[mkt] if x[1]]
                say("%s: %d of %d sampled names drawn with a candle of the last 12 days" % (mkt, len(ok), len([x for x in results[mkt] if x[1] is not None])))
                for sym, good, note, asked in results[mkt]:
                    say("    %s %-14s %s | asked: %s" % ("ok " if good else "-- ", sym, note, asked))
            ctx.close()
            browser.close()

        r.section("3. the chart proxy's daily bars, asked directly")
        def ohlc(t):
            url = "%s/ohlc?ticker=%s&span=day&days=400&_=%d%s" % (PROXY, urllib.parse.quote(t), int(time.time()), ("&" + PROOF["q"]) if PROOF["q"] else "")
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "jh-ops-probe/1.0", "Accept": "application/json"}), timeout=40) as resp:
                    d = json.loads(resp.read())
                bars = d.get("bars") or []
                age = round((time.time() - bars[-1]["time"]) / 86400, 1) if bars else None
                return len(bars), age, str(d.get("source") or "")[:50]
            except urllib.error.HTTPError as e:
                return 0, None, "HTTP %s" % e.code
            except Exception as e:  # noqa: BLE001
                return 0, None, type(e).__name__
        otc = spread(by.get("otc", []), ROUTE_OTC)
        seen, fresh = {}, 0
        for t in otc:
            if time.time() - started > BUDGET_S + 240:
                break
            n, age, src = ohlc(t)
            kind = re.sub(r"\d+", "#", src) if n else ("no bars" + ((" (" + src + ")") if src.startswith("HTTP") else ""))
            good = n >= 20 and age is not None and age <= 12
            fresh += 1 if good else 0
            seen.setdefault((kind, "fresh" if good else ("old or thin" if n else "none")), []).append(t)
        asked = sum(len(v) for v in seen.values())
        say("OTC names asked: %d (a spread of the %d listed): %d answered with at least 20 daily bars, the newest within 12 days = %.0f%%" % (asked, len(by.get("otc", [])), fresh, 100.0 * fresh / max(1, asked)))
        for (kind, state), names in sorted(seen.items(), key=lambda kv: -len(kv[1])):
            say("    %3d %-11s %s  e.g. %s" % (len(names), state, kind, names[:6]))
        for t in ANCHORS["stocks"] + ANCHORS["otc"]:
            n, age, src = ohlc(t)
            say("    %-6s %d bars, newest %s days old, source %r" % (t, n, age, src))

        r.section("4. what the warehouse and FMP's own lists keep")
        try:
            found = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/fmp/", Delimiter="/").get("CommonPrefixes", [])
            folders = sorted(pp["Prefix"].split("/")[-2] for pp in found)
            say("the FMP bank's folders that look like lists: %s (of %d folders)" % ([f for f in folders if re.search(r"list|symbol|available|search|director", f)], len(folders)))
        except Exception as e:  # noqa: BLE001
            say("the FMP bank's folders could not be listed (%s)" % type(e).__name__)

        def kept(key):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                return "kept (%s)" % h["LastModified"].strftime("%m-%d")
            except Exception:  # noqa: BLE001
                return "-"
        for mkt, names, sym in (("otc", otc[::max(1, len(otc) // 14)][:14], lambda t: t.replace(".", "-")), ("crypto", sample["crypto"][:14], lambda t: t[2:]),
                                ("fx", sample["fx"][:14], lambda t: t[2:]), ("indices", sample["indices"][:8], lambda t: "^" + t[2:])):
            line = []
            for t in names:
                s = sym(t)
                line.append("%s %s%s" % (t, kept("data/warm/fmp/historical-price-eod-full/%s.json.gz" % s), ("/" + kept("data/warm/exchange-bars/%s.json.gz" % s)) if mkt in ("crypto", "fx") else ""))
            say("%s - price bank%s: %s" % (mkt, " / coin bank" if mkt in ("crypto", "fx") else "", "; ".join(line)))
        r.kv(**{("drawn_" + k): sum(1 for x in v if x[1]) for k, v in results.items()}, otc_route_fresh=fresh, otc_route_asked=asked)
    return 0


if __name__ == "__main__":
    sys.exit(main())
