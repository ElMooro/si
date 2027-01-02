"""ops 19116 (pictures of monthly Copp on Bitcoin and Ethereum, each page opened fresh, desktop and phone; changes nothing) - was ops 19113 - live proof that change views stay readable on coins (Khalid 2027-01-01 "Why doesn't coppock work on btc and eth"):
monthly Copp on BTC, ETH, ETC, SOL and DOGE fits the years after launch with a note naming the years off the scale; SPY, the S&P 500
and NVDA fit exactly as before (no note); YoY %, YoY chg and YoY Z checked on Bitcoin; 5Y refits; search for ETH lists Ethereum first;
the axis drag still stretches the scale. Screenshots in SHOT blocks. Changes nothing."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19116_coin_copp_pictures"
BASE = "https://justhodl.ai"


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.jhSetMode && window.jhGetView && window.jhClipState)") is True:
            page.wait_for_timeout(1500)
            return True
        page.wait_for_timeout(1000)
    return False


def settle(page, sym, tf):
    for _ in range(45):
        page.wait_for_timeout(1000)
        v = safe_eval(page, "() => { const v = window.jhGetView(); return {s: v.symbol, tf: v.tf, n: (window.lastBars||[]).length}; }") or {}
        if (v.get("n") or 0) > 30 and (tf is None or v.get("tf") == tf) and (sym is None or str(v.get("s", "")).upper() == sym.upper()):
            page.wait_for_timeout(1500)
            return True
    return False


def unit(page, u):
    if u == "lin":
        return safe_eval(page, """() => { const b = [...document.querySelectorAll('[data-q^="unit:"].on')].find(x => x.offsetParent !== null); if (b) b.click(); return true; }""")
    return safe_eval(page, """() => { const b = [...document.querySelectorAll('[data-q="unit:%s"]')].find(x => x.offsetParent !== null); if (!b) return false;
      if (!b.classList.contains('on')) b.click(); return true; }""" % u)


def state(page):
    return safe_eval(page, "() => window.jhClipState()") or {}


with report(NAME) as r:
    shots, read = {}, {}
    for _ in range(60):
        try:
            if 'a line of its own and may wrap' in p8040.get('/jh-chart-engine.js'):
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            for sym in ("BTC-USD", "ETH-USD"):
                kw = dict(viewport={"width": vw, "height": vh})
                if phone:
                    kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
                ctx = br.new_context(**kw)
                ctx.add_cookies([DOOR.cookie()])
                ctx.route("**/*", DOOR.as_the_app())
                page = ctx.new_page()
                wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                safe_eval(page, "() => { window.jhSetTf('1M'); return 1; }")
                settle(page, sym, "1M")
                unit(page, "cop")
                page.wait_for_timeout(5000)
                st = state(page)
                read["%s %s" % (name, sym)] = st
                r.log("%s %s: %s" % (name, sym, json.dumps(st)))
                shots["%s-%s-copp" % (name, sym.split("-")[0].lower())] = page.screenshot(type="jpeg", quality=75)
                ctx.close()
        br.close()
    r.kv(readings=read)
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.ok("pictures taken")
