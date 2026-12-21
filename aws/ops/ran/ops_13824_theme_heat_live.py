"""ops 13824 - live proof of the hottest themes desk (Khalid, 2026-12-21 17:33 UTC: "pick the hottest theme and etf thats
gaining momentum and atrraction and huge etf inflows ... a hearmap that would rank the etfs and stocks based on that").

  1. waits for the site to serve theme-heat.html and jh-theme-heat.js and for data/theme-heat.json from engine 1.0.1.
  2. in a real browser (desktop 1440, phone 390): the page draws the status, today tiles (S&P 500 first), the theme heat map,
     the theme table (S&P 500 pinned first, hottest next), a theme's history chart (and its change-on-a-year, heat and attention
     views), the fund and stock heat maps and tables (S&P 500 first) and the tested record; every colour mode redraws the map;
     a press on a theme tile opens that theme; the GO catalog on chart.html lists THEME. Screenshots in SHOT blocks.
Changes nothing.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_13824_theme_heat_live"
BASE = "https://justhodl.ai"

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the page and the engine's document")
    live = False
    for _ in range(80):
        try:
            if "th-stockmap" in p8040.get("/theme-heat.html") and 'VERSION = "1.0.0"' in p8040.get("/jh-theme-heat.js") \
                    and '"version":"1.0.1"' in p8040.get("/data/theme-heat.json?x=%d" % time.time()).replace(" ", "") \
                    and 'id: "THEME"' in p8040.get("/jh-chart-bbgo.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves theme-heat.html, jh-theme-heat.js, GO THEME and data/theme-heat.json 1.0.1"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            press = page.tap if phone else page.click

            r.section(name + " theme-heat.html")
            page.goto("%s/theme-heat.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-th-ready')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2500)
            info = safe_eval(page, """() => {
                const q = (s) => document.querySelector(s), qa = (s) => document.querySelectorAll(s);
                const t1 = q('#th-themes tbody tr'), e1 = q('#th-etfs tbody tr'), s1 = q('#th-stocks tbody tr');
                const heats = [].map.call(qa('#th-themes tr[data-id] .th-h'), x => parseFloat(x.textContent));
                let sorted = true; for (let i = 1; i < heats.length; i++) if (!(isNaN(heats[i]) || heats[i - 1] >= heats[i])) sorted = false;
                return {ready: document.body.getAttribute('data-th-ready'), status: (q('#th-status') || {}).textContent.slice(0, 400),
                  tiles: qa('#th-today .pm-tile').length, first_tile: ((q('#th-today .pm-tile .lbl') || {}).textContent || ''),
                  map: qa('#th-map .th-cell').length, etfmap: qa('#th-etfmap .th-cell').length, stockmap: qa('#th-stockmap .th-cell').length,
                  theme_bench: !!(t1 && t1.classList.contains('bench')), etf_bench: !!(e1 && e1.classList.contains('bench')), stock_bench: !!(s1 && s1.classList.contains('bench')),
                  themes: qa('#th-themes tr[data-id]').length, sorted, first_theme: ((q('#th-themes tr[data-id] .nm') || {}).textContent || ''),
                  detail: (q('#th-d-title') || {}).textContent, detail_chart: qa('#th-d-chart canvas').length, rec_chart: qa('#th-rec-chart canvas').length,
                  record: ((q('#th-record') || {}).textContent || '').slice(0, 300), wide: document.documentElement.scrollWidth > window.innerWidth + 4};
            }""") or {}
            r.log("%s: %s" % (name, json.dumps(info)[:2500]))
            check(info.get("ready") == "1" and info.get("tiles") == 5 and info.get("first_tile") == "S&P 500" and info.get("map", 0) >= 40 and info.get("etfmap", 0) >= 60
                  and info.get("stockmap", 0) >= 60 and info.get("theme_bench") and info.get("etf_bench") and info.get("stock_bench") and info.get("themes", 0) >= 40
                  and info.get("sorted") and info.get("detail_chart") == 1 and info.get("rec_chart") == 1 and "Hottest five" in (info.get("record") or ""),
                  "%s: status, 5 tiles (S&P 500 first), theme/fund/stock heat maps, tables with S&P 500 pinned first and hottest next, theme chart, record" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-map", "s-themes", "s-theme", "s-etfs", "s-stocks", "s-record"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-map'); if (e) e.scrollIntoView({block:'start'}); }")
                colors = {}
                for m in ("momentum", "attention", "inflows", "change", "year", "heat"):
                    press("button[data-th-mode='%s']" % m, timeout=8000)
                    page.wait_for_timeout(400)
                    colors[m] = safe_eval(page, "() => { const c = document.querySelector('#th-map .th-cell'); return c ? c.style.background : ''; }")
                check(len(set(colors.values())) >= 3, "%s: every colour mode redraws the map: %s" % (name, colors))
                press("button[data-th-mode='change']", timeout=8000)
                page.wait_for_timeout(400)
                shots["%s-map-heat-change" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-th-mode='heat']", timeout=8000)
                cell = safe_eval(page, "() => { const c = [].slice.call(document.querySelectorAll('#th-map .th-cell'))[3]; return c ? c.getAttribute('data-key') : null; }")
                press("#th-map .th-cell[data-key='%s']" % cell, timeout=8000)
                page.wait_for_timeout(1500)
                sel = safe_eval(page, "() => document.getElementById('th-d-sel').value")
                check(sel == cell, "%s: a press on a theme tile opens that theme: %s -> %s" % (name, cell, sel))
                for v in ("yoy", "heat", "heatyoy", "attn", "level"):
                    press("button[data-th-chart='%s']" % v, timeout=8000)
                    page.wait_for_timeout(700)
                    ok = safe_eval(page, "() => document.querySelectorAll('#th-d-chart canvas').length === 1 && !document.querySelector('#th-d-chart .pm-empty')")
                    check(bool(ok), "%s: theme chart view %s draws" % (name, v))
                    if v in ("yoy", "heat"):
                        shots["%s-theme-%s" % (name, v)] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => { const e = document.getElementById('s-record'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-th-rec='years']", timeout=8000)
                page.wait_for_timeout(800)
                shots["%s-record-years" % name] = page.screenshot(type="jpeg", quality=60)
                page.select_option("#th-s-sel", "semis")
                page.wait_for_timeout(800)
                st = safe_eval(page, "() => ({n: document.querySelectorAll('#th-stockmap .th-cell').length, first: ((document.querySelector('#th-stocks tbody tr') || {}).className || '')})") or {}
                check(st.get("n", 0) >= 10 and st.get("first") == "bench", "%s: picking Semiconductors shows its stocks, S&P 500 first: %s" % (name, st))
                shots["%s-stocks-semis" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: page press failed (%s)" % (name, str(e)[:200]))
            r.kv(**{"%s_errors" % name: errs[:6]})
            if errs:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            if not phone:
                r.section("GO command on chart.html")
                page.goto("%s/chart.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                go = None
                for _ in range(40):
                    go = safe_eval(page, "() => window.jhBbGo && window.jhBbGo.catalog ? window.jhBbGo.catalog().filter(f => /^TH(EME|MAP|ETF|STK|REC)$/.test(f.id)).map(f => f.id + ' ' + f.href) : null")
                    if go:
                        break
                    page.wait_for_timeout(1000)
                check(bool(go) and len(go) == 5 and any(x.startswith("THEME /theme-heat.html") for x in go), "GO lists the hottest themes commands: %s" % go)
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
        r.fail("hottest themes live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("hottest themes live: page, heat maps, theme views, record and GO, desktop and phone")
