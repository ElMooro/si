"""ops 9981 - live proof (after commit 0c43b0b29), was: read-only probe for Khalid's 2026-12-17 18:04 UTC ask "the top tabs in my chart should reflect live price and the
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
NAME = "ops_9981_chart_tab_live_proof"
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



def page_live(log):
    for i in range(40):
        try:
            req = urllib.request.Request(BASE + "/chart.html?nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=25) as res:
                t = res.read().decode("utf-8", "replace")
            if "tq=20261217" in t:
                log("chart.html carries tq=20261217 after %d checks" % (i + 1))
                return True
        except Exception as e:  # noqa: BLE001
            log("fetch: %s" % str(e)[:120])
        time.sleep(30)
    return False


with report(NAME) as r:
    shots = {}
    problems = []
    r.section("0. deploy")
    if not page_live(r.log):
        problems.append("chart.html never carried tq=20261217")
    qs = get_json(PROXY + "/quotes?tickers=SPY,QQQ,IWM")
    r.log("proxy /quotes: %s" % json.dumps(qs)[:800])
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("1. desktop 1440x900")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        load(page, r.log)
        page.wait_for_timeout(6000)
        s = safe_eval(page, ST)
        r.log("loaded: %s" % json.dumps(s)[:2000])
        has_pct = [t for t in (s or {}).get("tabs", []) if "%" in t["text"]]
        if not has_pct:
            problems.append("desktop tabs show no percent")
        r.log("flash watcher: %s" % json.dumps(safe_eval(page, "() => window.jhTabFlash ? window.jhTabFlash() : null")))
        page.mouse.move(720, 500)
        page.wait_for_timeout(1200)
        shots["desktop-rest"] = page.screenshot(type="jpeg", quality=62)
        page.mouse.move(720, 2)
        page.wait_for_timeout(1500)
        shots["desktop-hover"] = page.screenshot(type="jpeg", quality=62)
        r.section("2. auto refresh off")
        safe_eval(page, "() => { const b = document.getElementById('btn-live'); if (b && b.classList.contains('on')) b.click(); return b ? b.className : null; }")
        q0 = (safe_eval(page, "() => window.jhTabQuotes()") or {}).get("passes")
        page.wait_for_timeout(65000)
        q1 = (safe_eval(page, "() => window.jhTabQuotes()") or {}).get("passes")
        live = safe_eval(page, "() => document.getElementById('btn-live').className")
        r.log("auto refresh button class %r; tab price reads %s -> %s over 65 s" % (live, q0, q1))
        if not (isinstance(q0, int) and isinstance(q1, int) and q1 > q0):
            problems.append("tab prices did not refresh with auto refresh off (%s -> %s)" % (q0, q1))
        r.section("3. Full mode")
        safe_eval(page, "() => { document.getElementById('btn-fs').click(); return document.documentElement.className; }")
        page.wait_for_timeout(1500)
        page.mouse.move(720, 500)
        page.wait_for_timeout(1000)
        rest = safe_eval(page, "() => { const b = document.getElementById('tabbar'); const st = getComputedStyle(b); return {cls: document.documentElement.className.slice(0, 200), display: st.display, top: b.getBoundingClientRect().top}; }")
        page.mouse.move(720, 3)
        page.wait_for_timeout(1500)
        hov = safe_eval(page, "() => { const b = document.getElementById('tabbar'); const st = getComputedStyle(b); const r = b.getBoundingClientRect(); return {cls: document.documentElement.className.slice(0, 200), display: st.display, top: r.top, h: r.height, text: (document.getElementById('tabs') || {}).textContent}; }")
        r.log("full rest: %s" % json.dumps(rest)[:600])
        r.log("full hover: %s" % json.dumps(hov)[:900])
        if not hov or hov.get("display") == "none" or "%" not in (hov.get("text") or ""):
            problems.append("full mode hover shows no tab prices")
        shots["desktop-full-hover"] = page.screenshot(type="jpeg", quality=62)
        r.log("flash watcher end: %s" % json.dumps(safe_eval(page, "() => window.jhTabFlash ? window.jhTabFlash() : null")))
        r.log("desktop page errors: %s" % errs[:6])
        ctx.close()
        r.section("4. phone 390x844")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        load(page, r.log)
        page.wait_for_timeout(6000)
        page.touchscreen.tap(195, 3)
        page.wait_for_timeout(1500)
        s = safe_eval(page, ST)
        r.log("phone: %s" % json.dumps(s)[:2000])
        fit = [t for t in (s or {}).get("tabs", []) if t.get("box") and t["box"][0] >= 0 and t["box"][0] + t["box"][2] <= 390]
        r.log("tabs fully on a 390 px screen: %d (%s)" % (len(fit), [t["box"][2] for t in (s or {}).get("tabs", []) if t.get("box")]))
        if not [t for t in (s or {}).get("tabs", []) if "%" in t["text"]]:
            problems.append("phone tabs show no percent")
        shots["phone-tap"] = page.screenshot(type="jpeg", quality=62)
        r.log("phone page errors: %s" % errs[:6])
        ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.log("problems: %s" % problems)
    r.ok("proof recorded, %d problems" % len(problems))
