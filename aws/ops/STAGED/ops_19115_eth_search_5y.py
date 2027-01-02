"""ops 19115 (checks ETH search order and the 5Y refit on the live chart; changes nothing) - was ops 19113 - live proof that change views stay readable on coins (Khalid 2027-01-01 "Why doesn't coppock work on btc and eth"):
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

NAME = "ops_19115_eth_search_5y"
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
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            wait(page, "%s/chart.html?s=BTC-USD&nocache=%d" % (BASE, time.time() * 1000))
            safe_eval(page, "() => { window.jhSetTf('1M'); return 1; }")
            settle(page, "BTC-USD", "1M")
            unit(page, "cop")
            page.wait_for_timeout(4000)
            a = state(page)
            safe_eval(page, """() => { const b = [...document.querySelectorAll("[data-view='5y']")].find(x => x.offsetParent !== null) || document.querySelector("#rngbar [data-view='5y']"); if (b) b.click(); return !!b; }""")
            page.wait_for_timeout(3500)
            b = state(page)
            check(bool(a.get("fit")) and not b.get("fit") and not b.get("note"), "%s BTC Copp: all history leaves 2011-2018 off (%s); 5Y fits its own five years with no note (%s)" % (name, a.get("note"), b))
            shots["%s-btc-copp-5y" % name] = page.screenshot(type="jpeg", quality=70)
            rows = safe_eval(page, """() => { const si = document.getElementById('symin'); if (si) { si.value = 'ETH'; si.dispatchEvent(new Event('input', {bubbles: true})); }
              else if (window.jhOpenSearch) window.jhOpenSearch();
              const inp = document.getElementById('ssin'); if (!si && inp) { inp.value = 'ETH'; inp.dispatchEvent(new Event('input', {bubbles: true})); }
              return [...document.querySelectorAll('#ssres .ss-hit')].slice(0, 4).map(e => e.textContent.replace(/\\s+/g, ' ').trim().slice(0, 70)); }""") or []
            page.wait_for_timeout(600)
            shots["%s-search-eth" % name] = page.screenshot(type="jpeg", quality=70)
            check(bool(rows) and "ETH-USD" in rows[0] and "ETC" not in rows[0], "%s: typing ETH lists Ethereum first (%s)" % (name, rows))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        r.fail("; ".join(fails[:6]))
        sys.exit(1)
    r.ok("ETH finds Ethereum first; 5Y refits Bitcoin's Copp")
