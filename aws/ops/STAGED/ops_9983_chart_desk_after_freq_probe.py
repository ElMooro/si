"""ops 9983 - read-only probe (9982 found desk buttons fine after pc1 and drawdown; this repeats the app test exactly: pc1, then monthly, then reset to levels): the Windows app build fails since 17:50 UTC Dec 17 because a desk opened by its chart button (Plumbing, Liquidity) never shows its overlay. Records what clicking btn-plumb / btn-liq does on chart.html. Header kept from 9980: read-only probe for Khalid's 2026-12-17 18:04 UTC ask "the top tabs in my chart should reflect live price and the
percentage change". Opens chart.html (desktop 1440x900 and a phone) during the US session, records what each top tab says
(jhTabQuotes: last, change, source), whether the tab strip is on screen at rest and on hover, and compares the tab figures with
the data proxy's /quotes and Yahoo's current price. Throwaway browser storage only; changes nothing.
"""
import base64
import importlib.util
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_9983_chart_desk_after_freq_probe"
safe_eval = p8040.safe_eval
ST = """() => { const box = e => { if (!e) return null; const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  const strip = document.getElementById('tabs'), bar = document.getElementById('tabbar');
  const tabs = strip ? Array.from(strip.querySelectorAll('.tab[data-id]')).map(t => ({id: t.dataset.id, text: t.textContent.replace(/\\s+/g, ' ').trim(), box: box(t)})) : [];
  return {tabbar: box(bar), strip: box(strip), fs: document.documentElement.className.slice(0, 200), tabs: tabs,
    q: window.jhTabQuotes ? window.jhTabQuotes() : null, vw: innerWidth, vh: innerHeight, now: Date.now()}; }"""


def get_json(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)"})
        with urllib.request.urlopen(req, timeout=25) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def load(page, log):
    page.goto("%s/chart.html?nocache=%d#s=SPY&tf=1d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && window.jhTabQuotes)") is True:
            break
        page.wait_for_timeout(1000)



OV = """() => { const o = document.getElementById('ws-overlay'); const f = o && o.querySelector('iframe');
  return {on: !!(o && o.classList.contains('on')), cls: o ? o.className : null, src: f ? (f.getAttribute('src') || f.src) : '', html: document.documentElement.className.slice(0, 160)}; }"""
CLICK = """(id) => { const b = document.getElementById(id); if (!b) return {missing: true};
  const r = b.getBoundingClientRect(); const st = getComputedStyle(b);
  const info = {onclick: typeof b.onclick, ws: typeof window.jhOpenWorkspace, display: st.display, vis: st.visibility, box: [r.left, r.top, r.width, r.height], parent: b.parentElement ? (b.parentElement.id || b.parentElement.className) : null};
  try { b.click(); info.clicked = true; } catch (e) { info.err = String(e); } return info; }"""
CLOSE = "() => { const x = document.getElementById('wsx'); if (x) x.click(); return 1; }"

with report(NAME) as r:
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1024, "height": 720})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:300]))
        page.on("console", lambda m: errs.append("console " + m.type + ": " + m.text[:200]) if m.type == "error" else None)
        load(page, r.log)
        page.wait_for_timeout(8000)
        for step in ("app test sequence",):
            r.section(step)
            r.log("icons: %s" % json.dumps(safe_eval(page, "() => { var q=document.querySelector('#legend .jhfu-q'); if(!q) return 'none'; var p=q.querySelector(\"[data-q='unit:pc1']\"); p.click(); var m=q.querySelector(\"[data-q='freq:m']\"); var off=m.classList.contains('off'); if(!off) m.click(); return {off: off, units: !!document.querySelector('#legend .jhfu-u > .jhfu-b'), freqMenu: !!document.querySelector('#legend .jhfu-f'), legend: (document.getElementById('legend')||{}).innerHTML ? document.getElementById('legend').innerHTML.slice(0, 1500) : ''}; }")))
            page.wait_for_timeout(3000)
            r.log("state: %s" % json.dumps(safe_eval(page, "() => { var v=window.jhGetView?window.jhGetView():{}; var s=window.jhFredUnits?window.jhFredUnits.get():{}; return {mode:v.mode, s:s}; }")))
            r.log("reset: %s" % json.dumps(safe_eval(page, "() => { if(window.jhFredUnits) window.jhFredUnits.set({unit:'lin',freq:''}); return 1; }")))
            page.wait_for_timeout(2000)
            for bid in ("btn-plumb", "btn-liq"):
                info = page.evaluate(CLICK, bid)
                page.wait_for_timeout(3000)
                r.log("%s: click %s -> overlay %s" % (bid, json.dumps(info), json.dumps(safe_eval(page, OV))))
                safe_eval(page, CLOSE)
                page.wait_for_timeout(1500)
        shot = page.screenshot(type="jpeg", quality=60)
        r.log("errors so far: %s" % json.dumps([e for e in errs if "404" not in e][:10]))
        ctx.close()
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        load(page, r.log)
        page.wait_for_timeout(8000)
        r.log("phone tabs: %s" % json.dumps(safe_eval(page, ST))[:1200])
        pshot = page.screenshot(type="jpeg", quality=62)
        for name, img in (("desktop-after", shot), ("phone-rest", pshot)):
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.log("errors: %s" % json.dumps(errs[:15]))
        ctx.close()
        br.close()
    r.ok("probe recorded")
