"""ops 19110 - live proof that YTD % on the main chart shows every year (Khalid 2026-12-28 17:26 UTC "Spy history stops at
29 dec 2025"; commit 2d517bdc). SPY in YTD % on weekly, daily and monthly bars, range All: the live engine's YTD maths run on the
chart's own loaded bars must keep every bar, and the first bar drawn must be the first bar loaded. Also NVDA and the S&P 500,
desktop and phone. Screenshots in SHOT blocks. Changes nothing."""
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

NAME = "ops_19110_ytd_all_live"
BASE = "https://justhodl.ai"
PROBE = """async () => {
  const src = await (await fetch('/jh-chart-engine.js?probe=' + Date.now(), {cache: 'no-store'})).text();
  const i = src.indexOf('function computeChange'), j = src.indexOf('if(m==="fromhigh"', i);
  const f = new Function('REVM', src.slice(i, j) + 'return null;} return computeChange;')(undefined);
  const d = (window.lastBars || []).filter(b => b && isFinite(b.close));
  const out = f(d, 'ytd') || [];
  const day = t => new Date(t * 1000).toISOString().slice(0, 10);
  const v = window.jhGetView();
  return {sym: v.symbol, tf: v.tf, mode: v.mode, bars: d.length, pts: out.length, firstBar: d.length ? day(d[0].time) : '', firstPt: out.length ? day(out[0].time) : '',
    lastPt: out.length ? +out[out.length - 1].value.toFixed(2) : null, fixed: src.includes('every year, not only this one')};
}"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 30 && window.jhSetMode && window.jhGetView)") is True:
            page.wait_for_timeout(1500)
            return True
        page.wait_for_timeout(1000)
    return False


def settle(page, sym, tf):
    for _ in range(40):
        page.wait_for_timeout(1000)
        v = safe_eval(page, "() => { const v = window.jhGetView(); return {s: v.symbol, tf: v.tf, n: (window.lastBars||[]).length}; }") or {}
        if (v.get("n") or 0) > 30 and (tf is None or v.get("tf") == tf):
            page.wait_for_timeout(1500)
            return True
    return False


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1800])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if "every year, not only this one" in p8040.get("/jh-chart-engine.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "the YTD fix is live in jh-chart-engine.js"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(5000)
            if not check(ok, "%s: chart loaded" % name):
                ctx.close()
                continue
            cases = (("SPY", "1w"), ("SPY", "1d"), ("SPY", "1M"), ("NVDA", "1d"), ("^GSPC", "1w")) if not phone else (("SPY", "1w"),)
            for sym, tf in cases:
                safe_eval(page, "() => { window.jhGoSymbol(%r); return 1; }" % sym)
                settle(page, sym, None)
                safe_eval(page, "() => { window.jhSetTf(%r); return 1; }" % tf)
                settle(page, sym, tf)
                safe_eval(page, "() => { window.jhSetMode('ytd'); const b = document.querySelector(\"#rngbar [data-view='all']\"); if (b) b.click(); return 1; }")
                page.wait_for_timeout(3500)
                st = page.evaluate(PROBE)
                r.log("%s %s %s: %s" % (name, sym, tf, json.dumps(st)))
                check(st.get("mode") == "ytd" and st.get("bars", 0) > 30 and st.get("pts") == st.get("bars") and st.get("firstPt") == st.get("firstBar"),
                      "%s %s %s: YTD %% keeps every bar (%s of %s, from %s)" % (name, sym, st.get("tf"), st.get("pts"), st.get("bars"), st.get("firstPt")))
                if sym == "SPY" and tf in ("1w",):
                    check(st.get("firstBar", "9999") < "2000-01-01", "%s SPY weekly: stored history starts %s (none missing)" % (name, st.get("firstBar")))
                    shots["%s-spy-%s-ytd" % (name, tf)] = page.screenshot(type="jpeg", quality=65)
            safe_eval(page, "() => { window.jhSetMode('price'); return 1; }")
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("YTD every year: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("YTD % shows every year on SPY (weekly, daily, monthly), NVDA and the S&P 500, desktop and phone")
