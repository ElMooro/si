"""ops 9980 - read-only probe for Khalid's 2026-12-17 18:04 UTC ask "the top tabs in my chart should reflect live price and the
percentage change". Opens chart.html (desktop 1440x900 and a phone) during the US session, records what each top tab says
(jhTabQuotes: last, change, source), whether the tab strip is on screen at rest and on hover, and compares the tab figures with
the data proxy's /quotes and Yahoo's current price. Throwaway browser storage only; changes nothing.
"""
import base64
import importlib.util
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_9980_chart_tab_quotes_probe"
safe_eval = p8040.safe_eval
ST = """() => { const box = e => { if (!e) return null; const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  const strip = document.getElementById('tabs'), bar = document.getElementById('tabbar');
  const tabs = strip ? Array.from(strip.querySelectorAll('.tab[data-id]')).map(t => ({id: t.dataset.id, text: t.textContent.replace(/\\s+/g, ' ').trim(), box: box(t)})) : [];
  return {tabbar: box(bar), strip: box(strip), fs: document.documentElement.className.slice(0, 200), tabs: tabs,
    q: window.jhTabQuotes ? window.jhTabQuotes() : null, vw: innerWidth, vh: innerHeight, now: Date.now()}; }"""


def get_json(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)"})
        with urllib.request.urlopen(req, timeout=25) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def load(page, log):
    page.goto("%s/chart.html?nocache=%d#s=SPY&tf=1d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && window.jhTabQuotes)") is True:
            break
        page.wait_for_timeout(1000)


with report(NAME) as r:
    shots = {}
    r.section("0. sources from the runner")
    qs = get_json(PROXY + "/quotes?tickers=SPY,QQQ,IWM,NVDA,AAPL")
    r.log("proxy /quotes: %s" % json.dumps(qs)[:1500])
    for sym in ("SPY", "QQQ", "^GSPC", "BTC-USD"):
        y = get_json(PROXY + "/yf-ohlc?symbol=%s&range=5d&interval=1d" % urllib.request.quote(sym))
        try:
            m = y["chart"]["result"][0]["meta"]
            r.log("yahoo %s: price %s prevClose %s chartPrev %s time %s" % (sym, m.get("regularMarketPrice"), m.get("previousClose"), m.get("chartPreviousClose"), m.get("regularMarketTime")))
        except Exception:  # noqa: BLE001
            r.log("yahoo %s: %s" % (sym, json.dumps(y)[:400]))
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for label, opts in (("desktop", dict(viewport={"width": 1440, "height": 900})),
                            ("phone", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2))):
            r.section("1. %s" % label)
            ctx = br.new_context(**opts)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            load(page, r.log)
            for wait in (5, 40, 40):
                page.wait_for_timeout(wait * 1000)
                s = safe_eval(page, ST)
                r.log("%s after +%ds: %s" % (label, wait, json.dumps(s)[:2500]))
            if label == "desktop":
                page.mouse.move(720, 500)
                page.wait_for_timeout(1200)
                shots["desktop-rest"] = page.screenshot(type="jpeg", quality=62)
                page.mouse.move(720, 2)
                page.wait_for_timeout(1500)
                r.log("hover: %s" % json.dumps(safe_eval(page, ST))[:1500])
                shots["desktop-hover"] = page.screenshot(type="jpeg", quality=62)
            else:
                shots["phone-rest"] = page.screenshot(type="jpeg", quality=62)
                page.touchscreen.tap(195, 3)
                page.wait_for_timeout(1500)
                r.log("tap top: %s" % json.dumps(safe_eval(page, ST))[:1500])
                shots["phone-tap"] = page.screenshot(type="jpeg", quality=62)
            r.log("%s page errors: %s" % (label, errs[:6]))
            ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.ok("probe recorded")
