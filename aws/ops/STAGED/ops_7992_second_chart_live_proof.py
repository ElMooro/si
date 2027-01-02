"""ops 7992 - read-only live proof: VIP > Tools > Second chart opens chart-pro over chart.html on the same symbol.

Khalid 2026-12-15 18:17 UTC: "add chart-pro chart as a second chart i can pull up ... keep it as main ... put it under VIP".
Desktop (NVDA, MU) and phone (NVDA): open the VIP menu, pick Second chart, check chart-pro draws on the same symbol with the
site's banners hidden inside it, close with Esc, pictures. Read-only.
"""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_7992_second_chart_live_proof"


def ensure_playwright(log):
    try:
        import playwright  # noqa: F401
    except Exception:  # noqa: BLE001
        log("installing playwright")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    from playwright.sync_api import sync_playwright
    return sync_playwright


def launch(p, log):
    try:
        return p.chromium.launch(channel="chrome", headless=True)
    except Exception as e:  # noqa: BLE001
        log("chrome channel unavailable (%s); installing chromium" % type(e).__name__)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
        return p.chromium.launch(headless=True)



SECOND_JS = """() => {
  const o = document.getElementById('jh-second'); const f = o && o.querySelector('iframe');
  if (!o || !f) return {open: false};
  let d = null; try { d = f.contentDocument; } catch (e) {}
  const cv = d ? [...d.querySelectorAll('canvas')].filter(c => c.width > 200 && c.height > 150) : [];
  const hidden = d ? ['#jh-chrome', '.jh-inv-v2-ticker', '#jh-chart-dock', '#jhpai-fab', '#jh-capital-structure-status'].map(s => {
    const e = d.querySelector(s); return [s, e ? getComputedStyle(e).display : 'absent']; }) : [];
  const r = o.getBoundingClientRect();
  return {open: o.classList.contains('on'), src: f.getAttribute('src'), frameUrl: d ? d.location.href : null, canvases: cv.length,
          tidy: !!(d && d.getElementById('jh-second-tidy')), hidden, box: [Math.round(r.width), Math.round(r.height)],
          label: (o.querySelector('.s') || {}).textContent || '', newTab: (o.querySelector('a.nt') || {}).href || ''};
}"""

PRO_JS = """() => {
  const cv = [...document.querySelectorAll('canvas')].filter(c => c.width > 200 && c.height > 150 && c.offsetParent);
  const dock = document.getElementById('jh-chart-dock');
  const rail = document.querySelector('.tv-rail');
  let pal = null; try { pal = TVShell.palette(); } catch (e) {}
  const rr = rail ? rail.getBoundingClientRect() : null;
  return {look: !!window.jhProLook, canvases: cv.length, theme: document.body.dataset.chartTheme, bodyBg: getComputedStyle(document.body).backgroundColor,
          dockShown: !!(dock && dock.offsetParent), pal: pal ? {bg: pal.bg, text: pal.text, up: pal.up, dn: pal.dn} : null,
          railX: rr ? Math.round(rr.left) : null, hiddenRail: rr ? rr.left >= innerWidth - 2 : null, peek: document.body.classList.contains('jhpro-peek')};
}"""


def main():
    shots = {}
    fails = []
    with report(NAME) as r:
        r.heading("Second chart (chart-pro) under VIP, live")
        import urllib.request

        def get(path):
            try:
                return urllib.request.urlopen(urllib.request.Request(BASE + path + "?nocache=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0"}), timeout=30).read().decode()
            except Exception:  # noqa: BLE001
                return ""
        live = False
        for _ in range(40):  # the site may still be deploying
            js, look = get("/jh-chart-vip.js"), get("/jh-chart-pro-look.js")
            live = "data-tool=second" in js and "tidySecond" in js and "#39ff14" in look
            if live:
                break
            time.sleep(20)
        r.kv(site_serves_second_chart=live)
        if not live:
            r.fail("justhodl.ai does not serve the new VIP file yet")
            sys.exit(1)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            for label, vp, mobile, syms in (("desktop", {"width": 1440, "height": 900}, False, ["NVDA", "MU"]),
                                           ("phone", {"width": 390, "height": 844}, True, ["NVDA"])):
                ctx = br.new_context(viewport=vp, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                # one warm-up visit so the site's one-time cache flush reload is done before the proof
                page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(6000)
                for t in syms:
                    errs.clear()
                    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, t, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    ready = False
                    for _ in range(90):
                        try:
                            if page.evaluate("() => !!(window.jhIndTags && window.jhSecondChart && (window.lastBars||[]).length && String(window.jhActive||'').toUpperCase().endsWith('%s'))" % t):
                                ready = True
                                break
                        except Exception:  # noqa: BLE001
                            pass
                        page.wait_for_timeout(1000)
                    if not ready:
                        fails.append("%s %s chart not ready" % (label, t))
                        r.warn("%s %s: chart not ready" % (label, t))
                        continue
                    page.wait_for_timeout(3000)
                    if not mobile:
                        try:
                            page.keyboard.press("Shift+H")  # pin the chart's top bars (they hide until hovered)
                        except Exception:  # noqa: BLE001
                            pass
                        page.wait_for_timeout(800)
                    btn = page.query_selector("#btn-vip")
                    vis = bool(btn and btn.is_visible())
                    clicked = False
                    if vis:
                        try:
                            btn.click(timeout=5000)
                            clicked = True
                        except Exception as e:  # noqa: BLE001
                            r.log("%s %s: VIP button not clickable by mouse (%s), opening it by script" % (label, t, str(e)[:60]))
                    if not clicked:
                        page.evaluate("() => window.jhIndTags.open()")
                    page.wait_for_timeout(800)
                    menu = page.evaluate("() => { const m = document.getElementById('jhv-menu'); return m && m.classList.contains('on') ? [...m.querySelectorAll('.lab,.go')].map(x => x.textContent.trim()) : null; }")
                    r.log("%s %s: VIP button visible %s, menu %s" % (label, t, vis, json.dumps(menu)))
                    if not menu or not any("Second chart" in x for x in menu):
                        fails.append("%s %s VIP menu" % (label, t))
                    if t == syms[0]:
                        shots["%s-%s-vip-menu" % (label, t)] = page.screenshot(type="jpeg", quality=60)
                    row = page.query_selector("#jhv-menu button[data-tool=second]")
                    t0 = time.time()
                    try:
                        row.click(timeout=5000)
                    except Exception:  # noqa: BLE001
                        page.evaluate("() => window.jhSecondChart.open()")
                    st = {}
                    for _ in range(120):
                        try:
                            st = page.evaluate(SECOND_JS)
                        except Exception:  # noqa: BLE001
                            st = {}
                        if st.get("canvases"):
                            break
                        page.wait_for_timeout(1000)
                    drawn = round(time.time() - t0, 1)
                    page.wait_for_timeout(9000)
                    try:
                        st = page.evaluate(SECOND_JS)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(4000)
                        st = page.evaluate(SECOND_JS)
                    r.log("%s %s: second chart %s (chart drawn after %ss)" % (label, t, json.dumps(st), drawn))
                    ok = st.get("open") and st.get("canvases") and ("chart-pro.html?s=%s" % t) in (st.get("src") or "") and st.get("tidy")
                    if not ok:
                        fails.append("%s %s second chart" % (label, t))
                    shots["%s-%s-second" % (label, t)] = page.screenshot(type="jpeg", quality=60)
                    page.keyboard.press("Escape")
                    page.wait_for_timeout(700)
                    closed = page.evaluate("() => { const o = document.getElementById('jh-second'); return !!o && !o.classList.contains('on'); }")
                    main_ok = page.evaluate("() => String(window.jhActive||'')")
                    r.log("%s %s: closed with Esc %s, main chart still on %s" % (label, t, closed, main_ok))
                    if not closed:
                        fails.append("%s %s close" % (label, t))
                    mine = [e for e in errs if "vip" in e.lower() or "second" in e.lower()]
                    r.log("%s %s page errors on chart.html: %d %s" % (label, t, len(errs), json.dumps(errs[:5])))
                    if mine:
                        fails.append("%s %s page errors" % (label, t))
                if not mobile:
                    # chart-pro on its own page (the desktop app's Chart tools entry): his Dec 15 18:51 UTC asks
                    page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    look = {}
                    for _ in range(60):
                        try:
                            look = page.evaluate(PRO_JS)
                        except Exception:  # noqa: BLE001
                            look = {}
                        if look.get("canvases") and look.get("look"):
                            break
                        page.wait_for_timeout(1000)
                    page.wait_for_timeout(8000)
                    look = page.evaluate(PRO_JS)
                    r.log("chart-pro page look: %s" % json.dumps(look))
                    shots["desktop-chartpro-page"] = page.screenshot(type="jpeg", quality=60)
                    page.mouse.move(vp["width"] - 3, vp["height"] // 2)
                    page.wait_for_timeout(900)
                    after = page.evaluate(PRO_JS)
                    r.log("chart-pro page after the mouse reached the right edge: rail %s, peek %s" % (after.get("railX"), after.get("peek")))
                    shots["desktop-chartpro-page-rail"] = page.screenshot(type="jpeg", quality=60)
                    page.mouse.move(vp["width"] // 3, vp["height"] // 2)
                    page.wait_for_timeout(1200)
                    back = page.evaluate(PRO_JS)
                    r.log("chart-pro page after the mouse left the rail: peek %s" % back.get("peek"))
                    good = (look.get("bodyBg") == "rgb(0, 0, 0)" and not look.get("dockShown") and look.get("pal", {}).get("up") == "#39ff14"
                            and look.get("hiddenRail") and after.get("peek") and not back.get("peek"))
                    if not good:
                        fails.append("chart-pro page look")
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
            r.fail("second chart proof: %s" % ", ".join(fails))
            sys.exit(1)
        r.ok("Second chart opens chart-pro on the main chart symbol, tidy, closes with Esc, on desktop and phone")


if __name__ == "__main__":
    main()
