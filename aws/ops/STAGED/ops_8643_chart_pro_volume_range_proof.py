#!/usr/bin/env python3
"""ops 8643 - proof that switching the second chart's volume modes (Vol, RVol, Buy/Sell, Delta) keeps the main chart on the
same dates, and pictures of each mode inside the VIP Second chart window on chart.html, where the panel fits. Read-only.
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

NAME = "ops_8643_chart_pro_volume_range_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MODES = ("vol", "rvol", "bs", "delta")
VOL_JS = """() => { try { const p = (window.State && State.activeChartPane) || 0, st = window.jhProVol && window.jhProVol.state(p);
  if (!st) return {none: true}; const pane = document.querySelector('.jhv-pane'); const r = pane ? pane.getBoundingClientRect() : null;
  return {bars: st.bars, cons: !!st.cons, exact: st.exact, parts: st.parts, est: st.partsEst, mode: st.mode, legend: (st.legend || '').slice(0, 220),
          range: st.range, panelRange: st.panelRange, dates: st.dates, panelDates: st.panelDates, top: r ? Math.round(r.top) : null, h: r ? Math.round(r.height) : 0,
          vh: window.innerHeight, vw: window.innerWidth,
          sw: r ? [...document.querySelectorAll('.jhcm')].filter(e => { const b = e.getBoundingClientRect(); return getComputedStyle(e).display !== 'none' && b.width > 0 && b.top >= r.top - 2 && b.bottom <= r.bottom + 2; }).length : null}; } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def ev(target, js, arg=None):
    try:
        return target.evaluate(js, arg) if arg is not None else target.evaluate(js)
    except Exception as e:  # noqa: BLE001
        return {"err": str(e)[:160]}


def same(a, b):
    return bool(a and b) and abs(a[0] - b[0]) <= 1.0 and abs(a[1] - b[1]) <= 1.0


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
                if "jhv-cv" in fetch(BASE + "/jh-chart-pro-vol.js?t=%d" % (time.time() * 1000)):
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        check(live, "the site serves the new chart-pro volume script")

        def wait_ready(target, crypto):
            st = {}
            for _ in range(120):
                st = ev(target, VOL_JS) or {}
                if st.get("bars") and st.get("cons") and (not crypto or st.get("exact")) and st.get("range"):
                    break
                target.wait_for_timeout(700) if hasattr(target, "wait_for_timeout") else time.sleep(0.7)
            return st

        def modes(target, label, crypto, page, pane_loc, keep_shots):
            ev(target, "() => window.jhProVol.setMode('vol')")
            time.sleep(1.5)
            base = (ev(target, VOL_JS) or {}).get("range")
            r.log("%s range before switching: %s" % (label, base))
            for i, mode in enumerate(MODES):
                ev(target, "(m) => window.jhProVol.setMode(m)", mode)
                time.sleep(1.8)
                st = ev(target, VOL_JS) or {}
                r.log("%s %s: range %s, dates %s, panel dates %s, legend %s" % (label, mode, st.get("range"), st.get("dates"), st.get("panelDates"), (st.get("legend") or "")[:160]))
                check(same(base, st.get("range")), "%s %s: main chart keeps its dates (%s -> %s)" % (label, mode, base, st.get("range")))
                check(bool(st.get("dates")) and st.get("dates") == st.get("panelDates"), "%s %s: volume panel shows the same dates as the candles (%s vs %s)" % (label, mode, st.get("dates"), st.get("panelDates")))
                check(st.get("sw") == 0, "%s %s: no Value / %% chg switch on the volume panel (%s)" % (label, mode, st.get("sw")))
                if mode == "bs":
                    check(bool(st.get("est")) != crypto, "%s Buy/Sell: %s" % (label, "exact Binance split" if crypto else "marked as an estimate"))
                if keep_shots:
                    shots["%s-%d-%s" % (label, i, mode)] = page.screenshot(type="jpeg", quality=62)
                    try:
                        shots["%s-%d-%s-panel" % (label, i, mode)] = pane_loc.screenshot(type="jpeg", quality=72)
                    except Exception as e:  # noqa: BLE001
                        r.warn("%s %s panel picture: %s" % (label, mode, str(e)[:100]))
            ev(target, "() => window.jhProVol.setMode('vol')")

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            r.section("1. chart-pro on its own: switching modes after a zoom")
            ctx = browser.new_context(viewport={"width": 1440, "height": 1000}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            for sym, crypto in (("BTCUSD", True), ("SPY", False)):
                page.goto("%s/chart-pro.html?s=%s&tf=1D&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                st = wait_ready(page, crypto)
                r.log("%s ready: %s" % (sym, json.dumps(st)[:500]))
                if not check(bool(st.get("range")), "%s: chart and volume panel ready" % sym):
                    continue
                page.mouse.move(700, 420)
                for _ in range(4):
                    page.mouse.wheel(0, -240)
                    page.wait_for_timeout(250)
                page.wait_for_timeout(1200)
                modes(page, "pro-" + sym, crypto, page, None, False)
            check(not errs, "chart-pro: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("2. VIP Second chart window on the main chart")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            for sym, crypto in (("BTCUSD", True), ("SPY", False)):
                page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    if ev(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                        break
                    page.wait_for_timeout(1000)
                ev(page, "() => { window.jhSecondChart.open(); return true; }")
                frame = None
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    el = page.query_selector("#jh-second iframe")
                    frame = el.content_frame() if el else None
                    if frame and ev(frame, "() => !!window.jhProVol && !!document.querySelector('.jhv-pane')") is True:
                        break
                if not check(frame is not None, "%s: the Second chart window opened with the volume panel" % sym):
                    continue
                st = wait_ready(frame, crypto)
                r.log("vip %s ready: %s" % (sym, json.dumps(st)[:500]))
                fits = bool(st.get("h")) and st.get("top") is not None and st["top"] + st["h"] <= (st.get("vh") or 0) + 1
                check(fits, "%s: the volume panel fits inside the Second chart window (top %s + %s px, window %s px)" % (sym, st.get("top"), st.get("h"), st.get("vh")))
                modes(frame, "vip-" + sym, crypto, page, frame.locator(".jhv-pane").first, True)
                ev(page, "() => { try { window.jhSecondChart.close && window.jhSecondChart.close(); } catch (e) {} return true; }")
            mainv = ev(page, "() => ({panes: document.querySelectorAll('.jhv-pane').length, proVol: !!window.jhProVol})")
            r.log("main chart page: %s" % mainv)
            check(not (mainv or {}).get("panes") and not (mainv or {}).get("proVol"), "the main chart's own volume is untouched")
            check(not errs, "chart.html: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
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
