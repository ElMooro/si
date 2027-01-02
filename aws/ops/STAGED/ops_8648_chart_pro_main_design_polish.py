#!/usr/bin/env python3
"""ops 8648 - polish after 8647 (site menu button over the ticker, blank price) - live proof of the second chart in the main chart's design (jh-chart-pro-main.js): one slim bar with the time frame
buttons, no header / tabs / DoD row / tool buttons / range box, no lines on the price, dates at the bottom under the volume.
Desktop VIP Second chart window on chart.html (SPY, BTCUSD), chart-pro on its own unchanged, phone. Read-only.
Khalid, 2026-12-16 21:25 UTC: "On the 2nd chst you should add date at the bottom and add time frame remove all lines from there and
that big bioc dod etc should be removed. 2nd chart should have the same design as main chart."
"""
from pathlib import Path
import base64
import importlib.util
import json, re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8648_chart_pro_main_design_polish"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PHONE_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1 jh-ops"
ST_JS = """() => { try { const st = window.jhProVol && window.jhProVol.state(0); if (!st) return {none: true};
  const ov = document.querySelector('.jhv-ov'), host = ov && ov.parentNode, leg = document.querySelector('.jhv-leg'), pane = document.querySelector('.jhv-pane');
  let ink = 0; if (ov && ov.width && ov.height) { const d = ov.getContext('2d').getImageData(0, 0, ov.width, ov.height).data; for (let i = 3; i < d.length; i += 16) if (d[i] > 0) ink++; }
  const vr = (() => { try { const tn = t => typeof t === 'number' ? t : typeof t === 'object' ? Date.UTC(t.year, t.month - 1, t.day) / 1000 : Date.parse(String(t).length <= 10 ? t + 'T00:00:00Z' : t) / 1000;
    const H = State._charts[0]; const r = H.chart.timeScale().getVisibleRange(); const a = H.bars.filter(b => tn(b.time) >= tn(r.from) && tn(b.time) <= tn(r.to));
    return {lo: Math.min(...a.map(b => +b.low)), hi: Math.max(...a.map(b => +b.high)), n: a.length}; } catch (e) { return null; } })();
  return {bars: st.bars, cons: !!st.cons, mode: st.mode, vp: st.vp, vwapMode: st.vwapMode, pick: st.vwapPick, overlay: st.overlay, size: st.overlaySize,
    host: host ? [host.clientWidth, host.clientHeight] : null, ink: ink, dates: st.dates, panelDates: st.panelDates, range: st.range, legend: (st.legend || '').slice(0, 260),
    legW: leg ? Math.round(leg.scrollWidth) : 0, paneW: pane ? Math.round(pane.clientWidth) : 0, vis: vr, vw: window.innerWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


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



DS_JS = """() => { try { const P = window.jhProMain; const H = State._charts && State._charts[0]; if (!P || !H || !H.chart) return {none: true};
  const st = P.state(); const o = H.chart.options(); const so = H.series && H.series.options ? H.series.options() : {};
  const axisH = (root) => { if (!root) return null; const rows = root.querySelectorAll('table tr'); if (!rows.length) return null; const last = rows[rows.length - 1];
    return Math.round(last.getBoundingClientRect().height); };
  let lines = null; try { const s = H.series; const a = s.createPriceLine({price: H.bars[H.bars.length - 1].close * 0.97, color: '#fff', title: '50 DMA'});
    const b = s.createPriceLine({price: H.bars[H.bars.length - 1].close * 1.03, color: '#fff', title: '\\u{1F514} 1'});
    lines = {dma: [a.options().lineVisible, a.options().axisLabelVisible], bell: [b.options().lineVisible, b.options().axisLabelVisible]}; s.removePriceLine(a); s.removePriceLine(b); } catch (e) { lines = {err: String(e).slice(0, 120)}; }
  const rail = document.getElementById('jhdk-rail'), bar = document.getElementById('jhdk-bar');
  const vs = window.jhProVol && window.jhProVol.state(0);
  const vis = (sel) => [...document.querySelectorAll(sel)].filter(n => n.getClientRects().length && getComputedStyle(n).display !== 'none' && getComputedStyle(n).visibility !== 'hidden').length;
  return Object.assign(st, {grid: [o.grid.vertLines.visible, o.grid.horzLines.visible], priceAxisDates: o.timeScale.visible, mainPriceLine: so.priceLineVisible,
    priceAxisH: axisH(document.getElementById('nch-chart-0')), volAxisH: axisH(document.querySelector('.jhv-cv')), lines: lines,
    rail: rail ? rail.querySelectorAll('button').length : 0, bar: bar ? bar.querySelectorAll('[data-tool]').length : 0,
    dates: vs && vs.dates, panelDates: vs && vs.panelDates, volBars: vs && vs.bars, overlay: !!(vs && vs.overlay),
    shown: {tabs: vis('#chart-tabs'), toolBtns: vis('.chart-toolbar .tool-btn'), strips: vis('.signal-strip,.ai-index-strip'), paneHead: vis('.pane-header'), hint: vis('.compare-strip'),
      stats: vis('.jhf-stats'), recs: vis('.jhb-recs i')}, vw: window.innerWidth, vh: window.innerHeight}); } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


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
                if "function fillPrice()" in fetch(BASE + "/jh-chart-pro-main.js?t=%d" % (time.time() * 1000)) and \
                        '"jh-chart-pro-main"' in fetch(BASE + "/jh-chart-pro-dock.js?t=%d" % (time.time() * 1000)) and \
                        "H0.chart === S.chart" in fetch(BASE + "/jh-chart-pro-vol.js?t=%d" % (time.time() * 1000)):
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        check(live, "the site serves the second chart's main-chart design")

        def wait(target, pred, n=90):
            st = {}
            for _ in range(n):
                st = ev(target, DS_JS) or {}
                if pred(st):
                    return st
                time.sleep(0.8)
            return st

        def prove(target, label, page, phone):
            st = wait(target, lambda s: s.get("on") and s.get("patched") and s.get("volBars") and s.get("priceAxisDates") is False and s.get("menu"), 120)
            r.log("%s: %s" % (label, json.dumps(st)[:1500]))
            dg = ev(target, """() => { const out = []; for (const [x, y] of [[14, 14], [20, 20], [22, 30]]) { const e = document.elementFromPoint(x, y);
              out.push(e ? {x: x, y: y, tag: e.tagName, id: e.id, cls: String(e.className).slice(0, 80), html: e.outerHTML.slice(0, 160),
                par: e.parentElement && (e.parentElement.tagName + '#' + e.parentElement.id + '.' + String(e.parentElement.className).slice(0, 60))} : null); }
              const intel = [...document.querySelectorAll('body *')].filter(n => n.children.length < 4 && /^\\s*\\S*\\s*INTEL\\s*$/.test(n.textContent || '') && n.getClientRects().length).slice(-2)
                .map(n => ({tag: n.tagName, id: n.id, cls: String(n.className).slice(0, 80), html: n.outerHTML.slice(0, 160), par: n.parentElement && (n.parentElement.tagName + '#' + n.parentElement.id + '.' + String(n.parentElement.className).slice(0, 60))}));
              const tk = document.getElementById('active-ticker'), tr = tk && tk.getBoundingClientRect();
              return {at: out, intel: intel, ticker: tr ? [Math.round(tr.left), Math.round(tr.top), Math.round(tr.width)] : null, price: (document.getElementById('active-price') || {}).textContent,
                tkFree: !!(tr && (() => { const h = document.elementFromPoint(tr.left + Math.min(8, tr.width / 2), tr.top + tr.height / 2); return h && h.closest && h.closest('#symbol-header'); })()),
                menuBtn: !!(document.getElementById('sb_btn') && document.getElementById('sb_btn').getClientRects().length)}; }""")
            dg = dg or {}
            r.log("%s overlap probe: %s" % (label, json.dumps(dg)[:1800]))
            check(st.get("on") is True and st.get("patched") is True, "%s: main-chart design on" % label)
            check(dg.get("tkFree") and not dg.get("menuBtn"), "%s: nothing covers the ticker (site menu button hidden: %s)" % (label, not dg.get("menuBtn")))
            check(bool(re.search(r"\d", dg.get("price") or "")), "%s: top bar shows a price (%s)" % (label, dg.get("price")))
            check(st.get("header") is False and st.get("chg") is False and st.get("box") is False,
                  "%s: chart-pro header, the DoD/WoW change row and the big range box are gone (header %s, change row %s, box %s)" % (label, st.get("header"), st.get("chg"), st.get("box")))
            sh = st.get("shown") or {}
            check(not any(sh.values()), "%s: no chart tabs, tool buttons, signal strips, pane title, drag hint, stats strip or recession bands: %s" % (label, sh))
            check(st.get("tfShown") and st.get("frames") == ["5m", "1H", "1D", "5Y", "1W", "1M", "MAX"] and st.get("tf"),
                  "%s: time frame buttons in the top bar %s, %s picked" % (label, st.get("frames"), st.get("tf")))
            check(0 < (st.get("toolbarH") or 0) <= 40 and st.get("menu"), "%s: one slim bar on top (%s px) with the Second chart menu in it" % (label, st.get("toolbarH")))
            check(st.get("grid") == [False, False] and st.get("mainPriceLine") is False, "%s: no grid and no dashed last-price line (grid %s)" % (label, st.get("grid")))
            ln = st.get("lines") or {}
            check(ln.get("dma") == [False, False] and ln.get("bell") == [True, True], "%s: a signal price line is hidden, a price alert still shows: %s" % (label, ln))
            check(st.get("priceAxisDates") is False and (st.get("volAxisH") or 0) >= 18 and (st.get("priceAxisH") or 0) < 18,
                  "%s: dates at the very bottom under the volume (time axis %s px under volume, %s px under price)" % (label, st.get("volAxisH"), st.get("priceAxisH")))
            check(st.get("dates") and st.get("dates") == st.get("panelDates"), "%s: volume and candles on the same dates %s" % (label, st.get("dates")))
            check(st.get("overlay"), "%s: volume at price / VWAP overlay still drawn" % label)
            check(st.get("rail", 0) >= 15 and st.get("bar", 0) >= 10, "%s: left tool bar (%s buttons) and bottom bar (%s tools) kept" % (label, st.get("rail"), st.get("bar")))
            shots[label + "-1-design"] = page.screenshot(type="jpeg", quality=66)
            # time frame: weekly, then back to daily
            ev(target, "() => { const b = [...document.querySelectorAll('#tf-bar .tf-btn')].find(x => x.textContent.trim() === '1W'); if (b) b.click(); return !!b; }")
            w = wait(target, lambda s: s.get("tf") == "1W" and s.get("volBars") and s.get("priceAxisDates") is False and s.get("dates") == s.get("panelDates"), 60)
            check(w.get("tf") == "1W" and w.get("priceAxisDates") is False and (w.get("volAxisH") or 0) >= 18, "%s: weekly picked from the bar, dates still at the bottom (%s)" % (label, w.get("dates")))
            shots[label + "-2-weekly"] = page.screenshot(type="jpeg", quality=66)
            ev(target, "() => { const b = [...document.querySelectorAll('#tf-bar .tf-btn')].find(x => x.textContent.trim() === '1D'); if (b) b.click(); return !!b; }")
            wait(target, lambda s: s.get("tf") == "1D" and s.get("volBars"), 60)

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            r.section("1. Desktop: VIP Second chart window on the main chart")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append((str(e) + " @ " + str(getattr(e, "stack", "") or "")[:400])[:520]))
            for sym in ("SPY", "BTCUSD"):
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
                    if frame and ev(frame, "() => !!(window.jhProMain && window.jhProVol && document.querySelector('.jhv-cv'))") is True:
                        break
                if not check(frame is not None and ev(frame, "() => !!window.jhProMain") is True, "%s: Second chart window open" % sym):
                    continue
                prove(frame, "vip-" + sym, page, False)
                ev(page, "() => { try { window.jhSecondChart.close && window.jhSecondChart.close(); } catch (e) {} return true; }")
            mainv = ev(page, "() => ({look: document.documentElement.classList.contains('jh-look-main'), pm: !!window.jhProMain})")
            check(not (mainv or {}).get("look") and not (mainv or {}).get("pm"), "the main chart itself is untouched: %s" % mainv)
            check(not errs, "chart.html: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))

            r.section("2. Desktop: chart-pro on its own keeps its full tool page")
            page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            al = {}
            for _ in range(60):
                page.wait_for_timeout(1000)
                al = ev(page, "() => window.jhProMain ? {on: window.jhProMain.on, chg: !!document.querySelector('#chg-bar') && getComputedStyle(document.querySelector('#chg-bar')).display !== 'none', header: getComputedStyle(document.querySelector('.header')).display !== 'none'} : null") or {}
                if al:
                    break
            check(al.get("on") is False and al.get("chg") and al.get("header"), "chart-pro in its own tab is unchanged: %s" % al)
            ctx.close()

            r.section("3. Phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=PHONE_UA, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append((str(e) + " @ " + str(getattr(e, "stack", "") or "")[:400])[:520]))
            page.goto("%s/chart-pro.html?s=SPY&look=main&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            prove(page, "phone-SPY", page, True)
            fit = ev(page, "() => { const t = document.querySelector('.chart-toolbar'); return t ? {sw: t.scrollWidth, cw: t.clientWidth} : null; }")
            r.log("phone top bar widths %s" % fit)
            check(not errs, "phone chart-pro: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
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
