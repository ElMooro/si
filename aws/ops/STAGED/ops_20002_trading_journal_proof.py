#!/usr/bin/env python3
"""ops 20002 - Trading journal proven live (Khalid, 2027-01-01 17:11 UTC) on desktop and two phone widths: empty, then a TEST COPY. The test copy
is an answer put in front of the page in this browser alone: made-up trades at real closing prices, marked as a test by the page, which then refuses to
save. His own journal is never read here and never written. Pictures stay with the run that asked for them (TJ_SHOTS), never in the repository."""
from pathlib import Path
import datetime as dt
import importlib.util
import json
import os
import random
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, PROXY = "ops_20002_trading_journal_proof", "https://justhodl.ai", "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
OUT, LOCAL, T0 = os.environ.get("TJ_SHOTS"), os.environ.get("TJ_LOCAL"), time.time()
CSV = """"Activity Date","Process Date","Settle Date","Instrument","Description","Trans Code","Quantity","Price","Amount"
"11/20/2026","11/20/2026","11/23/2026","NVDA","NVIDIA","Sell","4","$150.00","$600.00"
"11/5/2026","11/5/2026","11/6/2026","NVDA","NVIDIA","Buy","4","$140.00","($560.00)"
"10/6/2026","10/6/2026","10/7/2026","AAPL","Apple","Buy","2","$330.00","($660.00)"
"10/1/2026","10/1/2026","10/1/2026","AAPL","Cash Div","CDIV","","","$0.52"
"""
STUB = """(() => { const a = { init: async () => {}, getUser: () => ({id: 'proof'}), getAccessToken: async () => 'proof', onChange: () => {}, openSignIn: () => {}, isSignedIn: () => true };
  Object.defineProperty(window, 'JustHodlAuth', { get: () => a, set: () => {}, configurable: false }); })();"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).innerText || '').slice(0, 700), H = document.documentElement;
  return { ready: H.getAttribute('data-tj-ready'), priced: H.getAttribute('data-tj-priced'), err: String(window.__tjErr || ''), status: t('#tj-status'), empty: t('#tj-empty'), test: t('#tj-test'), now: t('#s-now'), said: t('#tj-said'), score: t('#tj-score'), rows: n('#tj-list [data-id]'), first: t('#tj-list tbody tr'),
    drawn: ['curve','bars','year','scat','edge','fall','map','hold','hist','dow','run','dd','ord','mae'].map(k => [k, n('#tj-' + k + ' *')]),
    bad: (document.body.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: H.scrollWidth - H.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def made_up(log):
    """About seventy trades on real closes, dealt by a fixed dice roll. They are nobody's."""
    import jh_pass
    dice, px = random.Random(20270101), {}
    for s in ("NVDA", "AAPL", "MSFT", "AMD", "PLTR", "TSLA", "GLD", "XLE", "IWM", "QQQ", "BTC-USD", "ETH-USD"):
        u = PROXY + "/yf-ohlc?symbol=%s&range=5y&interval=1d" % s
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0", **jh_pass.headers(u)}), timeout=60) as f:
            j = json.loads(f.read())
        rows = j if isinstance(j, list) else j.get("bars") or j.get("candles") or j.get("data") or j.get("rows") or j.get("ohlc")
        px[s] = [(dt.datetime.fromtimestamp(b["time"], dt.timezone.utc).strftime("%Y-%m-%d"), b["close"]) for b in rows if b.get("close")]
        px[s] = [b for b in px[s] if b[0] >= "2025-02-01"]
    log("NVDA closes: %s" % [b for b in px["NVDA"] if "2026-12-08" <= b[0] <= "2026-12-31"])
    out = []
    for i in range(72):
        s = dice.choice(list(px))
        B, coin = px[s], s.endswith("-USD")
        a = dice.randrange(0, len(B) - 6)
        z = min(len(B) - 1, a + int(dice.choice([1, 3, 6, 12, 25, 50]) * (0.6 + dice.random())))
        q = dice.randint(2, 30) * 100 / B[a][1]
        q = round(q, 5) if coin else max(1, round(q))
        fills = [{"i": "b%d" % i, "d": B[a][0], "s": "B", "q": q, "p": B[a][1], "f": 1}]
        if i % 6 == 0 and z > a + 4:
            fills.append({"i": "m%d" % i, "d": B[(a + z) // 2][0], "s": "S", "q": round(q / 2, 5) if coin else max(1, q // 2), "p": B[(a + z) // 2][1], "f": 1})
        left = q - sum(f["q"] for f in fills if f["s"] == "S")
        if not (i % 12 == 5 and a > len(B) * 0.6) and left > 0:
            fills.append({"i": "s%d" % i, "d": B[z][0], "s": "S", "q": left, "p": B[z][1], "f": 1})
        out.append({"id": "t_test%d" % i, "ticker": s.replace("-USD", "") if coin else s, "kind": "coin" if coin else "stock", "direction": "LONG", "source": "typed", "fills": fills, "stop": round(B[a][1] * 0.92, 4) if i % 2 else None, "target": round(B[a][1] * 1.2, 4) if i % 3 else None,
                    "setup": ["Breakout", "Bought the dip", "Earnings", ""][i % 4], "tags": ["AI"] if s in ("NVDA", "AMD", "PLTR", "MSFT") else [], "rating": (i % 5) + 1 if i % 4 else None, "thesis": "Made-up note for the test copy.", "mistakes": ["Sold too early"] if i % 9 == 2 else ["No stop"] if i % 9 == 4 else [], "signals_used": []})
    return {"ok": True, "test": True, "trades": {"version": 1, "trades": out, "days": {}, "prefs": {"start": 10000}}}


def main():
    from ops_report import report
    import door_browser as D
    fails = []
    with report(NAME) as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
        r.heading("ops 20002 - trading journal, live%s" % (" (this checkout's files over the live site)" if LOCAL else ""))
        A, full, none = load("ops_6846"), made_up(r.log), {"ok": True, "trades": {"version": 0, "trades": []}}

        def late(_s, _f):
            raise TimeoutError("ten minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(600)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def own(f, kind):
                    return lambda route: route.fulfill(status=200, content_type=kind, body=(ROOT / f).read_text().replace("<head>", "<head><script src=\"/_door/shim.js\"></script>", 1) if f.endswith("html") else (ROOT / f).read_text())

                def open_page(w, h, path, answer, ready, tries=40):
                    ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA)
                    ctx.add_cookies([D.cookie()])
                    ctx.add_init_script(STUB)
                    ctx.route("**/*", D.as_the_app())
                    cors = {"access-control-allow-origin": BASE, "access-control-allow-headers": "*, authorization, content-type, x-jh-app", "access-control-allow-methods": "GET, POST, OPTIONS"}
                    sent = []

                    def trades(route):
                        if route.request.method == "POST":
                            sent.append(route.request.url)
                            return route.abort()
                        return route.fulfill(status=200, headers={**cors, "content-type": "application/json"}, body=json.dumps(answer))
                    ctx.route("**/owner-api/trades**", trades)
                    if LOCAL:
                        for f, kind in (("trade-journal.html", "text/html"), ("jh-trade-journal.js", "text/javascript"), ("jh-trade-core.js", "text/javascript"), ("jh-tool-cats.js", "text/javascript")):
                            ctx.route("%s/%s*" % (BASE, f), own(f, kind))
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    said = []

                    def price(x):
                        if "yf-ohlc" in x.url and len(said) < 4:
                            said.append(1)
                            r.log("  price answer %s %s" % (x.status, x.url.split("?")[-1][:60]))

                    def lost(x):
                        if "yf-ohlc" in x.url and len(said) < 4:
                            said.append(1)
                            r.log("  price lost: %s %s" % (x.failure, x.url.split("?")[-1][:60]))
                    page.on("response", price)
                    page.on("requestfailed", lost)
                    page.on("console", lambda m: r.log("  console: %s" % m.text[:260]) if "ohlc" in m.text and len(said) < 6 else None)
                    page.goto(BASE + path, wait_until="domcontentloaded", timeout=90000)
                    for _ in range(tries):
                        page.wait_for_timeout(1000)
                        try:
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs, sent

                def shot(page, n, whole=False):
                    if OUT:
                        page.wait_for_timeout(400)
                        page.screenshot(path="%s/%s.%s" % (OUT, n, "jpg" if whole else "png"), full_page=whole, **({"type": "jpeg", "quality": 60} if whole else {}))
                for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844), ("small", 360, 740)):
                    ctx, page, errs, sent = open_page(w, h, "/trade-journal.html?n=%d" % time.time(), none, "() => document.documentElement.getAttribute('data-tj-ready') !== null")
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    check(z["ready"] == "0" and "Your journal is empty" in z["empty"] and not z["err"] and not errs and not z["bad"] and z["wide"] <= 0, "%s, empty: says how to start, no script error, nothing off the side %s %s" % (label, errs[:2], {k: z[k] for k in ("ready", "err", "bad", "wide", "status")}))
                    shot(page, label + "-empty")
                    for k in ("add", "file"):
                        page.evaluate("(k) => { const b = document.querySelector('[data-do=' + k + ']'); if (b) b.click(); }", k)
                        page.wait_for_timeout(700)
                        shot(page, "%s-%s" % (label, k))
                    page.evaluate("(t) => window.JHTradeJournal.text(t, 'robinhood-made-up.csv')", CSV)
                    page.wait_for_timeout(900)
                    got = page.evaluate("() => (document.querySelector('#tj-prev') || {}).innerText || ''")
                    check("2 trades to save" in got and "NVDA" in got and not sent, "%s: a made-up broker file is read and shown before anything is saved: %s" % (label, got[:160].replace("\n", " ")))
                    page.evaluate("() => document.querySelector('#tj-prev').scrollIntoView()")
                    shot(page, label + "-preview")
                    ctx.close()
                    ctx, page, errs, sent = open_page(w, h, "/trade-journal.html?n=%d" % time.time(), full, "() => document.documentElement.getAttribute('data-tj-priced') === '1'", 60)
                    page.wait_for_timeout(2500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(z)[:3000]))
                    check(z["ready"] == "72" and z["priced"] == "1" and not z["err"] and not errs and not z["bad"], "%s, test copy: 72 made-up trades priced, no script error, no broken words %s" % (label, errs[:2]))
                    check("TEST COPY" in z["test"], "%s: the page says it is a test copy" % label)
                    check(all(k[1] > 5 for k in z["drawn"]), "%s: every chart drawn %s" % (label, [k for k in z["drawn"] if k[1] <= 5]))
                    check("S&P 500" in z["first"], "%s: the S&P 500 is the first row" % label)
                    check(z["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, z["wide"]))
                    shot(page, label + "-whole", True)
                    for s in ("now", "cal", "list", "spx", "said", "habits", "where", "time", "risk", "score"):
                        page.evaluate("(s) => { const e = document.getElementById('s-' + s); if (e) window.scrollTo(0, e.getBoundingClientRect().top + scrollY - 100); }", s)
                        shot(page, "%s-%s" % (label, s))
                    page.set_viewport_size({"width": w, "height": 1250 if w > 700 else 1400})
                    page.evaluate("() => window.scrollTo(0, 0)")
                    page.wait_for_timeout(800)
                    shot(page, label + "-top")
                    page.set_viewport_size({"width": w, "height": h})
                    page.evaluate("() => { const J = window.JHTradeJournal; J.openTrade(J.state.Z[3].t.id); }")
                    page.wait_for_timeout(900)
                    shot(page, label + "-trade")
                    check(page.evaluate("() => document.querySelectorAll('#tj-one path').length > 0 && !/NaN|undefined/.test(document.querySelector('#tj-pop').innerText)"), "%s: one trade opens with its chart" % label)
                    check(not sent, "%s: nothing was sent to be saved" % label)
                    ctx.close()
                ctx, page, errs, sent = open_page(1440, 900, "/carry-trade.html?n=%d" % time.time(), none, "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 24))")
                check(any("Trading journal" in t for t in tiles), "side menu icons: %s" % tiles[:6])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1200)
                shot(page, "icon")
                ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s: %s" % (time.time() - T0, repr(ex)[:300]))
        signal.alarm(0)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
