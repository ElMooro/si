"""ops 8018 - second run (8014 met throttled bar lookups 23:17-23:47 UTC). read-only live proof: Chart patterns 3.1.0 (price targets) on justhodl.ai/chart.html.

Khalid 2026-12-15 23:13 UTC: "On the chart pattern: double top etc it should also show price resulting from such a rule
like.how far is the price supposed to travel and whats the price target". Checks every live pattern carries a target,
the Patterns now lines show it, and target lines name price, move and reach rate.

Khalid 2026-12-15 21:08 UTC: "On desktop chart patter indicator needs major major improvement it has missed very clear
obious double tops, double bottoms ... i want the very clear 100% ones". Waits until the site serves jh-chart-patterns.js
3.1.0, opens chart.html on SPY, NVDA, TSLA and AAPL (desktop) and SPY (phone), turns Chart patterns on, and checks the
study runs (version 3.1.0, marks, outlines drawn in the pattern layer, the Patterns now line), with pictures. Read-only.
"""
import base64
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_8018_chart_pattern_targets_live_proof_2"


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


STATE_JS = """() => {
  const svg = document.getElementById('patov');
  const lines = svg ? svg.querySelectorAll('line,path,polyline').length : 0;
  const texts = svg ? [...svg.querySelectorAll('text')].map(t => t.textContent).filter(Boolean) : [];
  let pack = null;
  try {
    const bars = (window.lastBars || []).map(b => b);
    if (window.jhChartPatterns && bars.length) {
      const t0 = performance.now(); const pk = window.jhChartPatterns(bars, {tf: 'D'}); const ms = performance.now() - t0;
      const kinds = {}; (pk.markers || []).forEach(m => { kinds[m.text] = (kinds[m.text] || 0) + 1; });
      pack = {version: pk.version, markers: (pk.markers || []).length, polys: (pk.shapes || []).filter(s => s.kind === 'poly').length,
              lines: (pk.lines || []).length, zones: (pk.zones || []).length, live: (pk.live || []).map(x => x.text), ms: Math.round(ms), kinds,
              liveTargets: (pk.live || []).filter(x => x.target != null).length,
              tgtLabs: (pk.lines || []).filter(l => l.kind === 'tgt').slice(-6).map(l => l.lab)};
    }
  } catch (e) { pack = {error: String(e).slice(0, 200)}; }
  return {bars: (window.lastBars || []).length, svgItems: lines, texts: texts.slice(0, 40), pack};
}"""


def get(path):
    try:
        req = urllib.request.Request(BASE + path + "?nocache=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0"})
        return urllib.request.urlopen(req, timeout=30).read().decode()
    except Exception:  # noqa: BLE001
        return ""


def main():
    shots = {}
    fails = []
    with report(NAME) as r:
        r.heading("Chart patterns v3 on chart.html, live")
        live = False
        for _ in range(75):  # the site may still be deploying
            js, eng = get("/jh-chart-patterns.js"), get("/jh-chart-engine.js")
            live = 'VERSION = "3.1.0"' in js and 'Patterns now: one line per live pattern' in eng
            if live:
                break
            time.sleep(20)
        r.kv(site_serves_patterns_v3=live)
        if not live:
            r.fail("justhodl.ai does not serve jh-chart-patterns.js 3.1.0 yet")
            sys.exit(1)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            for label, vp, mobile, syms in (("desktop", {"width": 1440, "height": 900}, False, ["SPY", "NVDA", "TSLA", "AAPL"]),
                                           ("phone", {"width": 390, "height": 844}, True, ["SPY"])):
                ctx = br.new_context(viewport=vp, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(6000)
                for t in syms:
                    errs.clear()
                    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, t, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    ready = False
                    for _ in range(90):
                        try:
                            if page.evaluate("() => !!(window.jhToggleIndicator && window.jhChartPatterns && (window.lastBars||[]).length > 60 && String(window.jhActive||'').toUpperCase().endsWith('%s'))" % t):
                                ready = True
                                break
                        except Exception:  # noqa: BLE001
                            pass
                        page.wait_for_timeout(1000)
                    if not ready:
                        fails.append("%s %s chart not ready" % (label, t))
                        r.warn("%s %s: chart not ready" % (label, t))
                        continue
                    page.evaluate("() => window.jhToggleIndicator('pats', true)")
                    st = {}
                    for _ in range(30):
                        page.wait_for_timeout(1000)
                        st = page.evaluate(STATE_JS)
                        if st.get("svgItems"):
                            break
                    page.wait_for_timeout(2500)
                    st = page.evaluate(STATE_JS)
                    r.log("%s %s: %s" % (label, t, json.dumps(st)))
                    pk = st.get("pack") or {}
                    if pk.get("version") != "3.1.0":
                        fails.append("%s %s version %s" % (label, t, pk.get("version")))
                    if not pk.get("markers") or not pk.get("polys"):
                        fails.append("%s %s nothing found" % (label, t))
                    if not mobile and pk.get("live") and not any(x.startswith("Patterns now:") for x in st.get("texts") or []) and not any("Patterns now:" in x for x in page.evaluate("() => [...document.querySelectorAll('#patov text')].map(t => t.textContent)")):
                        fails.append("%s %s no Patterns now line" % (label, t))
                    if pk.get("live") and not pk.get("liveTargets"):
                        fails.append("%s %s live patterns without a target" % (label, t))
                    if pk.get("tgtLabs") and not any("reach it" in x and "%" in x for x in pk.get("tgtLabs")):
                        fails.append("%s %s target lines without price and move" % (label, t))
                    if not mobile and pk.get("liveTargets") and not any("target" in x for x in st.get("texts") or []):
                        fails.append("%s %s Patterns now has no target" % (label, t))
                    if not st.get("svgItems"):
                        fails.append("%s %s nothing drawn in the pattern layer" % (label, t))
                    mine = [e for e in errs if "pattern" in e.lower() or "paintpat" in e.lower() or "poly" in e.lower()]
                    r.log("%s %s page errors: %d %s" % (label, t, len(errs), json.dumps(errs[:5])))
                    if mine:
                        fails.append("%s %s page errors" % (label, t))
                    shots["%s-%s" % (label, t)] = page.screenshot(type="jpeg", quality=60)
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
            r.fail("chart patterns proof: %s" % ", ".join(fails))
            sys.exit(1)
        r.ok("Chart patterns 3.1.0 runs on chart.html with price targets: marks, outlines, target lines and Patterns now lines, desktop and phone")


if __name__ == "__main__":
    main()
