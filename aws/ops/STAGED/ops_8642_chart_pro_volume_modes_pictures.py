#!/usr/bin/env python3
"""ops 8642 - pictures of the second chart's (chart-pro) volume panel in each mode, on a tall window so the panel is in
view, plus the legend at rest (it now shows the last day the Binance split has filled instead of a dash). Read-only.
Khalid, 2026-12-16 17:05 UTC: "i just want the volume to be perfect so i can view the wyckoff tape".
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8642_chart_pro_volume_modes_pictures"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
VOL_JS = """() => { try { const p = (window.State && State.activeChartPane) || 0, st = window.jhProVol && window.jhProVol.state(p);
  if (!st) return {none: true}; const pane = document.querySelector('.jhv-pane'); const r = pane ? pane.getBoundingClientRect() : null;
  return {bars: st.bars, cons: !!st.cons, exact: st.exact, parts: st.parts, est: st.partsEst, mode: st.mode, legend: st.legend,
          top: r ? Math.round(r.top) : null, h: r ? Math.round(r.height) : 0}; } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        live = False
        for _ in range(45):
            try:
                if "back + srcNote" in fetch(BASE + "/jh-chart-pro-vol.js?t=%d" % (time.time() * 1000)):
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        check(live, "the site serves the new chart-pro volume script")
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 1300}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            for sym, tf, crypto in (("BTCUSD", "1D", True), ("ETHUSD", "1D", True), ("SPY", "1D", False)):
                page.goto("%s/chart-pro.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                st = {}
                for _ in range(120):
                    try:
                        st = page.evaluate(VOL_JS)
                    except Exception:  # noqa: BLE001
                        st = {}
                    if st.get("bars") and st.get("cons") and (not crypto or st.get("exact")):
                        break
                    page.wait_for_timeout(700)
                r.log("%s: %s" % (sym, json.dumps(st)[:600]))
                check(bool(st.get("bars")) and st.get("h", 0) >= 80 and (st.get("top") or 9999) + st.get("h", 0) <= 1300, "%s: panel in view (top %s, %s px)" % (sym, st.get("top"), st.get("h")))
                for i, mode in enumerate(("vol", "rvol", "bs", "delta")):
                    page.evaluate("(m) => window.jhProVol.setMode(m)", mode)
                    page.wait_for_timeout(1800)
                    s2 = page.evaluate(VOL_JS)
                    leg = s2.get("legend") or ""
                    r.log("%s %s at rest: %s" % (sym, mode, leg[:240]))
                    if mode in ("bs", "delta"):
                        check("—" not in leg.replace("Vol", "")[:200] or not crypto, "%s %s: the legend shows numbers at rest" % (sym, mode))
                    shots["%s-%d-%s-window" % (sym, i, mode)] = page.screenshot(type="jpeg", quality=60, clip={"x": 0, "y": 250, "width": 1440, "height": 1050})
                    try:
                        shots["%s-%d-%s-panel" % (sym, i, mode)] = page.locator(".jhv-pane").first.screenshot(type="jpeg", quality=70)
                    except Exception as e:  # noqa: BLE001
                        r.warn("%s %s panel picture: %s" % (sym, mode, str(e)[:100]))
                page.evaluate("() => window.jhProVol.setMode('vol')")
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
