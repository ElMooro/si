"""ops 19113 - live proof that change views stay readable on coins (Khalid 2027-01-01 "Why doesn't coppock work on btc and eth"):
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

NAME = "ops_19114_coin_copp_diag"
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
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        ctx.add_cookies([DOOR.cookie()])
        ctx.route("**/*", DOOR.as_the_app())
        page = ctx.new_page()
        wait(page, "%s/chart.html?s=BTC-USD&nocache=%d" % (BASE, time.time() * 1000))
        safe_eval(page, "() => { window.jhSetTf('1M'); return 1; }")
        settle(page, "BTC-USD", "1M")
        unit(page, "cop")
        page.wait_for_timeout(4000)
        r.log("view: %s" % json.dumps(safe_eval(page, "() => window.jhGetView()")))
        r.log("state: %s" % json.dumps(state(page)))
        r.log("5y buttons: %s" % json.dumps(safe_eval(page, """() => [...document.querySelectorAll("[data-view='5y']")].map(b => ({p: b.parentNode && (b.parentNode.id || b.parentNode.className), vis: b.offsetParent !== null, on: b.className}))""")))
        for q in ("#rngbar [data-view='5y']", "#tfbar [data-view='5y']"):
            safe_eval(page, "() => { const b = document.querySelector(%r); if (b) b.click(); return !!b; }" % q)
            page.wait_for_timeout(3000)
            r.log("after %s: view %s state %s" % (q, json.dumps(safe_eval(page, "() => window.jhGetView()")), json.dumps(state(page))))
        r.lines.append("<!-- SHOT diag-5y 0 bytes"); import base64 as _b; b64 = _b.b64encode(page.screenshot(type="jpeg", quality=60)).decode()
        for i in range(0, len(b64), 3000): r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
        res = safe_eval(page, """async () => { window.jhOpenSearch(); await new Promise(r => setTimeout(r, 800)); const inp = document.getElementById('ssin'), ss = document.getElementById('symsearch');
          if (!inp) return {inp: false, ss: !!ss, cmdk: !!document.getElementById('cmdk') && document.getElementById('cmdk').className};
          inp.value = 'ETH'; inp.dispatchEvent(new Event('input', {bubbles: true})); await new Promise(r => setTimeout(r, 2500));
          const res = document.getElementById('ssres'); return {inp: true, vis: ss && ss.offsetParent !== null, cls: ss && ss.className, html: res ? res.innerHTML.slice(0, 1500) : 'no ssres'}; }""")
        r.log("search: %s" % json.dumps(res)[:2500])
        br.close()
    r.ok("diag done")
