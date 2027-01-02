"""ops 8023 - read-only live proof: the pro chart tools on the main chart (chart.html), desktop and phone width.

Khalid, 2026-12-16 05:49 UTC: "Add whatever charting tools you deem important and vastly used in bloomberg and top charting platforms
to my chart". Checks on the live site, in a fresh browser with no account:
  1. the site serves the new engine and jh-chart-protools.js
  2. AAPL day bars: Indicators lists PRO CHART TOOLS; Expected range draws the cone right of the last bar with its 1 and 3 month
     ranges and how often price ended inside on AAPL's own history; Analyst price target draws the consensus target with its upside
  3. the Regression trend and Fixed range volume profile drawing tools, drawn with two clicks each, show the fit and POC / value area
  4. a phone's width: the cone draws, nothing off the side
  5. no script errors
Read-only; drawings live in this throwaway browser only. Pictures go in the report.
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

NAME = "ops_8023_chart_pro_tools_live_proof"
BASE = "https://justhodl.ai"

READY = "() => !!(window.lastBars && window.lastBars.length > 200 && window.jhToggleIndicator && window.jhSetTool)"
MENU = """() => { const b = document.getElementById('btn-ind'); if (!b) return null; b.click();
  const m = document.getElementById('menu'); const labs = m ? [...m.querySelectorAll('.lab')].map(x => x.textContent) : [];
  const rows = m ? [...m.querySelectorAll('[data-tog]')].map(x => x.getAttribute('data-tog')) : [];
  b.click(); return { labs, xrng: rows.includes('xrng'), anrt: rows.includes('anrt') }; }"""
PAT = """() => { const s = document.getElementById('patov'); const h = s ? s.innerHTML : '';
  const texts = s ? [...s.querySelectorAll('text')].map(t => t.textContent) : [];
  return { cone: (h.match(/rgba\\(255,179,0,\\.16\\)/g) || []).length, texts, pro: !!window.JHProTools, ver: window.JHProTools && window.JHProTools.VERSION,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
DRAW = """() => { const s = document.getElementById('draw'); return s ? [...s.querySelectorAll('text')].map(t => t.textContent) : []; }"""


def wait(page, js, n=60, ms=1500):
    for _ in range(n):
        page.wait_for_timeout(ms)
        v = p8040.safe_eval(page, js)
        if v:
            return v
    return None


def run(page, r, label, phone, fails, shots):
    errs = []
    page.on("pageerror", lambda e: errs.append(str(e)[:200]))
    page.goto("%s/chart.html?s=AAPL&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    if not wait(page, READY):
        fails.append("%s: the chart did not load AAPL bars" % label)
        return
    page.wait_for_timeout(2500)
    if not phone:
        m = p8040.safe_eval(page, MENU) or {}
        r.log("%s menu: %s" % (label, json.dumps(m)[:600]))
        if not (m.get("xrng") and m.get("anrt") and "PRO CHART TOOLS" in (m.get("labs") or [])):
            fails.append("%s: Indicators has no PRO CHART TOOLS block with both studies (%s)" % (label, m))
    p8040.safe_eval(page, "() => { window.jhToggleIndicator('xrng', true); window.jhToggleIndicator('anrt', true); return 1; }")
    res = None
    for _ in range(40):
        page.wait_for_timeout(1000)
        res = p8040.safe_eval(page, PAT) or {}
        t = " | ".join(res.get("texts") or [])
        if res.get("cone") and "ended inside" in t and "Analyst target" in t:
            break
    res = res or {}
    t = " | ".join(res.get("texts") or [])
    r.log("%s overlay: %s" % (label, json.dumps(res)[:2500]))
    r.kv(**{label + "_cone_bands": res.get("cone"), label + "_tools_version": res.get("ver")})
    if not res.get("cone"):
        fails.append("%s: no expected range cone drawn" % label)
    if "1 month +1σ" not in t or "ended inside" not in t:
        fails.append("%s: the cone has no 1 month range or no measured record (%s)" % (label, t[:300]))
    if "Analyst target" not in t or "analysts" not in t:
        fails.append("%s: no analyst target line (%s)" % (label, t[:300]))
    if phone and res.get("wide", 1) > 0:
        fails.append("%s: page runs %s px off the side" % (label, res.get("wide")))
    shots[label + "-1-cone-target"] = page.screenshot(type="jpeg", quality=60)
    if not phone:
        p8040.safe_eval(page, "() => { window.jhToggleIndicator('xrng', false); window.jhToggleIndicator('anrt', false); return 1; }")
        box = page.query_selector("#chart").bounding_box()
        for tool, a, b, yv in (("regtrend", 0.25, 0.6, 0.45), ("frvp", 0.62, 0.9, 0.55)):
            ok = p8040.safe_eval(page, "() => window.jhSetTool('%s')" % tool)
            if not ok:
                fails.append("%s: tool %s is not on the chart" % (label, tool))
                continue
            page.mouse.click(box["x"] + box["width"] * a, box["y"] + box["height"] * yv)
            page.wait_for_timeout(500)
            page.mouse.click(box["x"] + box["width"] * b, box["y"] + box["height"] * (yv - 0.1))
            page.wait_for_timeout(1200)
        tx = p8040.safe_eval(page, DRAW) or []
        r.log("%s drawings: %s" % (label, tx[:40]))
        j = " | ".join(tx)
        if "r " not in j or "+2σ" not in j:
            fails.append("%s: regression trend shows no fit (%s)" % (label, j[:300]))
        if "POC " not in j or "value area" not in j:
            fails.append("%s: volume profile shows no POC / value area (%s)" % (label, j[:300]))
        shots[label + "-2-drawing-tools"] = page.screenshot(type="jpeg", quality=60)
    if errs:
        fails.append("%s: script errors: %s" % (label, "; ".join(errs[:3])))


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            try:
                if "function paintProTools(" in p8040.get("/jh-chart-engine.js") and "volProfile" in p8040.get("/jh-chart-protools.js"):
                    live = True
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:120])
            time.sleep(20)
        r.kv(deployed=live)
        if not live:
            r.fail("deploy not seen")
            sys.exit(1)
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            for label, vp, phone in (("desktop", dict(viewport={"width": 1440, "height": 900}), False),
                                     ("phone", dict(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2), True)):
                r.section(label)
                ctx = br.new_context(**vp)
                try:
                    run(ctx.new_page(), r, label, phone, fails, shots)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s" % (label, e))
                ctx.close()
            br.close()
        for k, img in sorted(shots.items()):
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails, screenshots=len(shots))
        if fails:
            r.fail("pro chart tools live check: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("expected range, analyst target, regression trend and fixed range volume profile draw live on desktop and phone")


if __name__ == "__main__":
    main()
