"""ops 8024 - read-only live proof: the pro chart tools after the fix, and the new portfolio optimizer and risk lab.

Khalid, 2026-12-16 05:49 UTC: "Add whatever charting tools you deem important and vastly used in bloomberg and top charting platforms
to my chart. Also add whatever popular features from hedge fund and institutional systems to my system".
ops 8023 found two gaps: the cone's 1 and 3 month labels sat past the right edge, and a volume profile clicked past the last bar drew
nothing. This rerun repeats every 8023 check on the fixed engine, then opens portfolio-lab.html (desktop and phone):
  1. the default cross-asset mix measures against the S&P 500: tiles, holdings table with the S&P 500 row first, growth and
     drawdown charts, risk share bars, efficient frontier with the four suggested mixes, correlation grid, slump replay since 1996,
     years against the S&P 500 back to 1996
  2. the Magnificent 7 preset runs and "Use these weights" puts the best return-for-risk weights in the box and reruns
  3. no NaN / undefined on the page, nothing off the side on a phone, no script errors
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

_spec = importlib.util.spec_from_file_location("p8023", str(ROOT / "aws/ops/STAGED/ops_8023_chart_pro_tools_live_proof.py"))
p8023 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8023)
p8040 = p8023.p8040

NAME = "ops_8024_pro_tools_fix_and_portfolio_lab_proof"
BASE = "https://justhodl.ai"

LAB = """() => { const A = window.jhPortfolioLab && window.jhPortfolioLab(); const q = s => document.querySelector(s);
  if (!A) return { ready: false, status: (q('#ps-status') || {}).textContent };
  const hold = [...document.querySelectorAll('#pl-hold tbody tr td:first-child')].map(td => td.textContent);
  return { ready: true, status: q('#ps-status').textContent, syms: A.syms, window: A.window,
    cagr: A.port.cagr, vol: A.port.vol, sharpe: A.port.sharpe, beta: A.port.beta, rf: A.rf,
    tiles: document.querySelectorAll('#pl-tiles .ps-tile').length, firstRows: hold.slice(0, 3),
    frontier: A.frontier.length, frontierPath: !!q('#pl-front path'), dots: document.querySelectorAll('#pl-front circle').length,
    maxSharpe: A.named.maxSharpe.w.map((w, i) => A.syms[i] + ' ' + (w * 100).toFixed(1)).filter(x => !/ 0\\.0$/.test(x)),
    minVarVol: A.named.minVar.vol, curVol: A.named.current.vol, riskSum: A.risk.reduce((a, b) => a + b, 0),
    corrCells: document.querySelectorAll('#pl-corr .ps-quilt div').length,
    slumps: A.stress.map(s => s.peak.slice(0, 7) + ' ' + (s.drop * 100).toFixed(1) + '% port ' + (s.port == null ? '-' : (s.port * 100).toFixed(1) + '%')),
    years: A.years.length, firstYear: A.years.length ? A.years[A.years.length - 1].year : null, measured: A.years.filter(y => y.port != null).length,
    growth: !!q('#pl-growth svg path'), dd: !!q('#pl-dd svg path'), bad: /NaN|undefined|Infinity/.test(q('#ps-host').innerText),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def lab(page, r, label, phone, fails, shots):
    errs = []
    page.on("pageerror", lambda e: errs.append(str(e)[:200]))
    page.add_init_script("try { localStorage.removeItem('jh-portlab'); } catch (e) {}")
    page.goto("%s/portfolio-lab.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    res = None
    for _ in range(60):
        page.wait_for_timeout(1500)
        res = p8040.safe_eval(page, LAB) or {}
        if res.get("ready"):
            break
    r.log("%s cross-asset: %s" % (label, json.dumps(res)[:3000]))
    if not res.get("ready"):
        fails.append("%s lab: never finished (%s)" % (label, (res or {}).get("status")))
        return
    if res.get("tiles") != 6 or not res.get("growth") or not res.get("dd") or not res.get("frontierPath"):
        fails.append("%s lab: tiles/charts missing (%s)" % (label, {k: res.get(k) for k in ("tiles", "growth", "dd", "frontierPath")}))
    if not (res.get("firstRows") or [""])[0].startswith("S&P 500"):
        fails.append("%s lab: S&P 500 row is not first (%s)" % (label, res.get("firstRows")))
    if res.get("dots", 0) < 12 + 5 or res.get("frontier", 0) < 5:
        fails.append("%s lab: frontier thin (%s points, %s dots)" % (label, res.get("frontier"), res.get("dots")))
    if not (abs((res.get("riskSum") or 0) - 1) < 1e-6 and res.get("minVarVol", 9) <= res.get("curVol", 0) + 1e-9):
        fails.append("%s lab: risk shares or lowest-risk mix wrong" % label)
    if res.get("corrCells", 0) < 13 * 13:
        fails.append("%s lab: correlation grid incomplete (%s)" % (label, res.get("corrCells")))
    if len(res.get("slumps") or []) < 6 or res.get("firstYear") != 1996 or res.get("measured", 0) < 15:
        fails.append("%s lab: history short (slumps %s, first year %s, measured years %s)" % (label, len(res.get("slumps") or []), res.get("firstYear"), res.get("measured")))
    if res.get("bad"):
        fails.append("%s lab: NaN/undefined on the page" % label)
    if phone and res.get("wide", 1) > 0:
        fails.append("%s lab: page runs %s px off the side" % (label, res.get("wide")))
    r.kv(**{label + "_lab_window": res.get("window"), label + "_lab_sharpe": res.get("sharpe"), label + "_lab_slumps": len(res.get("slumps") or [])})
    shots[label + "-3-lab-top"] = page.screenshot(type="jpeg", quality=60)
    if not phone:
        for sel in ("#s-frontier", "#s-stress", "#s-years"):
            el = page.query_selector(sel)
            if el:
                el.scroll_into_view_if_needed()
                page.wait_for_timeout(400)
                shots[label + "-4-lab-" + sel[3:]] = page.screenshot(type="jpeg", quality=60)
        page.click("[data-pl-preset=mag]")
        m = None
        for _ in range(40):
            page.wait_for_timeout(1500)
            m = p8040.safe_eval(page, LAB) or {}
            if m.get("ready") and "TSLA" in (m.get("syms") or []):
                break
        r.log("%s mag7: %s" % (label, json.dumps(m)[:1500]))
        if not (m.get("ready") and len(m.get("syms") or []) == 7):
            fails.append("%s lab: Magnificent 7 preset did not run" % label)
        else:
            page.select_option("#pl-usek", "maxSharpe")
            page.click("#pl-use")
            page.wait_for_timeout(6000)
            box = p8040.safe_eval(page, "() => document.getElementById('pl-input').value") or ""
            r.log("%s best return-for-risk weights in the box: %s" % (label, box))
            if not box or box == "AAPL, MSFT, NVDA, AMZN, GOOGL, META, TSLA":
                fails.append("%s lab: Use these weights did not fill the box" % label)
    if errs:
        fails.append("%s lab: script errors: %s" % (label, "; ".join(errs[:3])))


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        live = False
        for _ in range(70):
            try:
                if "function proSnapPts(" in p8040.get("/jh-chart-engine.js") and "function analyse(" in p8040.get("/jh-portfolio-lab.js") \
                        and "pl-frontier" not in p8040.get("/portfolio-lab.html") and "JHPortfolioLab.mount" in p8040.get("/portfolio-lab.html"):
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
                r.section(label + " chart")
                ctx = br.new_context(**vp)
                try:
                    p8023.run(ctx.new_page(), r, label, phone, fails, shots)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s chart: %s" % (label, e))
                ctx.close()
                r.section(label + " portfolio lab")
                ctx = br.new_context(**vp)
                try:
                    lab(ctx.new_page(), r, label, phone, fails, shots)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s lab: %s" % (label, e))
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
            r.fail("pro tools + portfolio lab live check: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("chart pro tools draw fully and the portfolio lab runs live on desktop and phone")


if __name__ == "__main__":
    main()
