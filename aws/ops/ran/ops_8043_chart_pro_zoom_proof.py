"""ops 8043 - read-only live proof: chart-pro has no Related research panel and has real + / - zoom.

Khalid, 2026-12-15 21:30 UTC (photo of the desktop app): "Remove this from chart -pro . Keep its chsrt for now add the + - to zoom in
and out in chart and improve it exponentially ... Keep the chart as is for now until we determine its quality".
Checks, on chart-pro's own page, in the VIP > Second chart frame on the main chart, and on a phone:
  1. the Related research side panel (jh-right-rail) is not on chart-pro;
  2. the floating zoom bar is on the chart, and its + / - / show all / latest buttons change what the chart shows;
  3. the toolbar's + and - and the + / - keys now zoom and leave the interval alone;
  4. the chart's colours (page background, chart background, candles) as they are now, since his photo looked light.
Read-only. Pictures go in the report.
"""
import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8043_chart_pro_zoom_proof"
BASE = "https://justhodl.ai"

STATE_JS = """() => {
  const vis = (el) => { if (!el) return false; const s = getComputedStyle(el), r = el.getBoundingClientRect(); return s.display !== 'none' && s.visibility !== 'hidden' && r.width > 0 && r.height > 0; };
  const out = {zoom: !!window.jhProZoom, rail: [...document.querySelectorAll('.jhr-wrap')].filter(vis).length,
               railScript: !!document.querySelector('script[src*="jh-right-rail"]'),
               bars: [...document.querySelectorAll('.jhz-bar')].filter(vis).length,
               bodyBg: getComputedStyle(document.body).backgroundColor};
  try {
    const p = State.activeChartPane || 0, c = ChartSync.charts.get(p);
    let H = State._charts && State._charts[p];
    if (!H || !H.chart || (c && c !== H.chart)) H = {chart: c || State.nativeChart, series: null};
    const host = document.getElementById('nch-chart-' + p);
    out.hostBg = host ? getComputedStyle(host).backgroundColor : null;
    if (H && H.chart) {
      const r = H.chart.timeScale().getVisibleLogicalRange();
      out.range = r ? [Math.round(r.from * 10) / 10, Math.round(r.to * 10) / 10] : null;
      out.width = r ? Math.round((r.to - r.from) * 10) / 10 : null;
      out.n = H.series && H.series.data ? H.series.data().length : null;
      try { out.pos = Math.round(H.chart.timeScale().scrollPosition() * 10) / 10; } catch (e) {}
      const o = H.chart.options();
      out.chartBg = o.layout && o.layout.background;
      out.text = o.layout && o.layout.textColor;
      try { const so = H.series.options(); out.candles = {up: so.upColor, down: so.downColor, wickUp: so.wickUpColor}; } catch (e) {}
    }
    out.tf = JSON.stringify(State.tf || null);
  } catch (e) { out.err = String(e).slice(0, 120); }
  return out;
}"""


def wait_deploy(r):
    for _ in range(60):
        js = p8040.get("/jh-chart-pro-zoom.js")
        page = p8040.get("/chart-pro.html")
        if "jhProZoom" in js and page and "jh-right-rail" not in page:
            r.kv(deployed=True)
            return True
        time.sleep(20)
    r.kv(deployed=False, zoom_js_live="jhProZoom" in p8040.get("/jh-chart-pro-zoom.js"),
         rail_still_baked="jh-right-rail" in p8040.get("/chart-pro.html"))
    return False


def wait_zoom(page, scope="page"):
    for _ in range(40):
        st = p8040.safe_eval(page, STATE_JS)
        if isinstance(st, dict) and st.get("zoom") and st.get("bars") and st.get("width"):
            return st
        page.wait_for_timeout(1000)
    return p8040.safe_eval(page, STATE_JS)


def press(page, sel):
    try:
        page.click(sel, timeout=8000)
    except Exception as e:  # noqa: BLE001
        return "click failed: %s" % str(e)[:80]
    page.wait_for_timeout(700)
    return p8040.safe_eval(page, STATE_JS)


def zoom_round(page, r, label, fails, toolbar=True):
    """press the floating buttons, the toolbar + / -, and the keys; each must change the visible width and not the interval"""
    st0 = wait_zoom(page)
    r.log("%s start: %s" % (label, json.dumps(st0)))
    if not (isinstance(st0, dict) and st0.get("bars") and st0.get("width")):
        fails.append("%s: no zoom bar or no chart range" % label)
        return st0
    if st0.get("rail"):
        fails.append("%s: Related research panel still shows" % label)
    w0, tf0 = st0["width"], st0.get("tf")
    sel = '[id^="nch-chart-"] .jhz-bar button[data-z="%s"]'
    a = press(page, sel % "in")
    b = press(page, sel % "out")
    c = press(page, sel % "out")
    d = press(page, sel % "fit")
    e = press(page, sel % "latest")
    steps = {"in": a, "out": b, "out2": c, "fit": d, "latest": e}
    for k, v in steps.items():
        r.log("%s %-6s -> %s" % (label, k, json.dumps({x: (v or {}).get(x) for x in ("range", "width", "tf")} if isinstance(v, dict) else v)))
    ok = isinstance(a, dict) and isinstance(c, dict) and a.get("width") and a["width"] < w0 and c.get("width") and c["width"] > a["width"]
    if not ok:
        fails.append("%s: floating + / - did not change the chart" % label)
    if toolbar:
        t1 = press(page, "#tf-zoom-in")
        t2 = press(page, "#tf-zoom-out")
        r.log("%s toolbar + -> %s ; toolbar - -> %s" % (label, json.dumps((t1 or {}).get("width") if isinstance(t1, dict) else t1),
                                                      json.dumps((t2 or {}).get("width") if isinstance(t2, dict) else t2)))
        before = (e or {}).get("width") if isinstance(e, dict) else None
        if not (isinstance(t1, dict) and before and t1.get("width") and t1["width"] < before and t1.get("tf") == tf0):
            fails.append("%s: toolbar + did not zoom (or changed the interval)" % label)
        p8040.safe_eval(page, "() => { if (document.activeElement && document.activeElement.blur) document.activeElement.blur(); return true; }")
        k0 = p8040.safe_eval(page, STATE_JS)
        page.keyboard.press("Equal")
        page.wait_for_timeout(600)
        k1 = p8040.safe_eval(page, STATE_JS)
        page.keyboard.press("Minus")
        page.wait_for_timeout(600)
        k2 = p8040.safe_eval(page, STATE_JS)
        r.log("%s keys: = %s -> %s ; - -> %s ; interval %s -> %s" % (label, (k0 or {}).get("width"), (k1 or {}).get("width"), (k2 or {}).get("width"),
                                                                   (k0 or {}).get("tf"), (k2 or {}).get("tf")))
        if not ((k1 or {}).get("width") and (k0 or {}).get("width") and k1["width"] < k0["width"] and (k2 or {}).get("tf") == tf0):
            fails.append("%s: + / - keys did not zoom (or changed the interval)" % label)
    return st0


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        if not wait_deploy(r):
            r.warn("deploy not seen yet; checking what is live")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(6000)

            r.section("1. chart-pro's own page")
            page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "pro", True):
                page.wait_for_timeout(6000)
                res = p8040.draw(page, "NVDA")
                r.log("NVDA: %s" % p8040.short(res))
                page.mouse.move(720, 500)
                st = zoom_round(page, r, "desktop", fails)
                r.kv(page_bg=(st or {}).get("bodyBg"), chart_bg=json.dumps((st or {}).get("chartBg")), candles=json.dumps((st or {}).get("candles")),
                     rail_script_on_page=(st or {}).get("railScript"))
                page.mouse.move(720, 760)
                page.wait_for_timeout(500)
                shots["desktop-chart-pro"] = page.screenshot(type="jpeg", quality=60)
            else:
                fails.append("chart-pro never ready")

            r.section("2. VIP > Second chart frame on the main chart")
            page.goto("%s/chart.html?s=AAPL&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if p8040.safe_eval(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                    break
                page.wait_for_timeout(1000)
            p8040.safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
            frame = None
            for _ in range(60):
                page.wait_for_timeout(1000)
                el = page.query_selector("#jh-second iframe")
                frame = el.content_frame() if el else None
                if frame and p8040.safe_eval(frame, "() => !!window.jhProZoom && !!document.querySelector('.jhz-bar')") is True:
                    break
            if frame:
                page.wait_for_timeout(3000)
                st = zoom_round(frame, r, "vip", fails, toolbar=False)
                outer = p8040.safe_eval(page, "() => { const f = document.querySelector('#jh-second iframe'); return f ? getComputedStyle(f).backgroundColor : null; }")
                r.kv(vip_page_bg=(st or {}).get("bodyBg"), vip_chart_bg=json.dumps((st or {}).get("chartBg")), vip_frame_bg=outer,
                     vip_candles=json.dumps((st or {}).get("candles")))
                shots["desktop-vip-second"] = page.screenshot(type="jpeg", quality=60)
            else:
                fails.append("VIP frame never loaded chart-pro with the zoom bar")

            ctx.close()
            r.section("3. phone, chart-pro's own page")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(5000)
            page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "phone", True):
                page.wait_for_timeout(6000)
                st = wait_zoom(page)
                r.log("phone start: %s" % json.dumps(st))
                a = None
                try:
                    page.tap('[id^="nch-chart-"] .jhz-bar button[data-z="in"]', timeout=8000)
                    page.wait_for_timeout(700)
                    a = p8040.safe_eval(page, STATE_JS)
                except Exception as e:  # noqa: BLE001
                    r.log("phone tap failed: %s" % str(e)[:100])
                r.log("phone after +: %s" % json.dumps((a or {}).get("width") if isinstance(a, dict) else a))
                if not (isinstance(st, dict) and isinstance(a, dict) and st.get("width") and a.get("width") and a["width"] < st["width"]):
                    fails.append("phone: + did not zoom")
                if isinstance(st, dict) and st.get("rail"):
                    fails.append("phone: Related research panel still shows")
                shots["phone-chart-pro"] = page.screenshot(type="jpeg", quality=60)
            else:
                fails.append("phone chart-pro never ready")
            ctx.close()
            br.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("chart-pro zoom proof: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("chart-pro: no Related research panel, + / - zoom works on the page, in the VIP frame and on a phone")


if __name__ == "__main__":
    main()
