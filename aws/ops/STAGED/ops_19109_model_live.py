"""ops 19109 - live proof of the next batch (Khalid 2026-12-28 14:18 UTC "Keep adding popular charting features and charting tools from
other high end platforms such as bloomberg"): the scoring model (view "model" in jh-chart-proviews 1.2.0, jh-chart-btst 1.1.0, GO STDY)
opened by a real press on the Analysis menu, a study ticked by a real press, the level changed; the two breadth rules in the strategy
ranking; the new highs minus new lows readout as a whole number (jh-chart-breadth 1.0.1). Desktop (S&P 500, NVDA) and a phone through GO.
Screenshots in SHOT blocks. Changes nothing."""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
from ops_report import report  # noqa: E402
import door_browser as DOOR  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_19109_model_live"
BASE = "https://justhodl.ai"
READ = """() => { const p = document.getElementById('jh-pv'); if (!p) return {open: false};
  const rows = [].slice.call(p.querySelectorAll('table[data-rank] tr[data-rule]')).map(tr => [tr.getAttribute('data-rule')].concat([].slice.call(tr.children).slice(0, 10).map(td => td.textContent)));
  const r = p.getBoundingClientRect(), v = p.querySelector('[data-verdict]'), notes = [].slice.call(p.querySelectorAll('.pvnote')).map(x => x.textContent);
  return {open: true, view: p.getAttribute('data-view'), ready: p.getAttribute('data-ready'), rows: rows, tiles: [].slice.call(p.querySelectorAll('.pvtile')).map(t => t.textContent),
    boxes: p.querySelectorAll('[data-stdy]').length, ticked: [].slice.call(p.querySelectorAll('[data-stdy]')).filter(x => x.checked).map(x => x.getAttribute('data-stdy')),
    verdict: v ? v.textContent : '', notes: notes, canvas: !!p.querySelector('canvas'), points: +((p.querySelector('canvas[data-model-points]') || {getAttribute: () => 0}).getAttribute('data-model-points')),
    w: Math.round(r.width), right: Math.round(r.right), vw: window.innerWidth, err: p.getAttribute('data-ready') === 'err' ? p.textContent.slice(0, 200) : ''}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhProViews && window.jhChartMenu)") is True:
            page.wait_for_timeout(2000)
            return True
        page.wait_for_timeout(1000)
    return False


def ready(page):
    page.wait_for_timeout(600)
    for _ in range(120):
        st = safe_eval(page, READ) or {}
        if st.get("ready") in ("1", "err"):
            return st
        page.wait_for_timeout(1000)
    return safe_eval(page, READ) or {}


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1800])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    live = False
    for _ in range(60):
        try:
            if "Scoring model (STDY)" in p8040.get("/jh-chart-proviews.js") and "STUDIES" in p8040.get("/jh-chart-btst.js?v=20261228b") \
                    and "data: function" in p8040.get("/jh-chart-breadth.js?v=20261228b"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-chart-proviews 1.2.0, jh-chart-btst 1.1.0 and jh-chart-breadth 1.0.1 are live"):
        sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            ctx.add_cookies([DOOR.cookie()])
            ctx.route("**/*", DOOR.as_the_app())
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            ok = False
            for _ in range(3):
                ok = wait(page, "%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(5000)
            if not check(ok, "%s: chart loaded" % name):
                ctx.close()
                continue
            safe_eval(page, "() => { try { localStorage.removeItem('jh-proviews-v1'); } catch (e) {} return 1; }")
            if not phone:
                safe_eval(page, "() => { const a = document.querySelector('#legend .leg-dia') || document.body; window.jhChartMenu(a); return 1; }")
                page.wait_for_timeout(800)
                try:
                    page.click("#chartm [data-pv=model]", timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "desktop: press on Scoring model failed (%s)" % str(e)[:200])
            else:
                safe_eval(page, "() => { if (window.jhBbGo && window.jhBbGo.run) window.jhBbGo.run('STDY', window.jhGetView().symbol); else window.jhProViews.open('model'); return 1; }")
            st = ready(page)
            check(st.get("view") == "model" and st.get("ready") == "1", "%s: the scoring model opens and finishes (%s)" % (name, st.get("err") or st.get("ready")))
            check(st.get("boxes", 0) >= 14, "%s: %s studies to pick from, ticked %s" % (name, st.get("boxes"), st.get("ticked")))
            check("luck" in (st.get("verdict") or "").lower() or "did not beat" in (st.get("verdict") or "").lower(), "%s: verdict %s" % (name, st.get("verdict")))
            check((st.get("points") or 0) > 50, "%s: equity and score drawn (%s points)" % (name, st.get("points")))
            r.log("%s tiles %s" % (name, st.get("tiles")))
            r.log("%s notes %s" % (name, st.get("notes")))
            if phone:
                check(st.get("right", 9999) <= vw + 1, "%s: the panel fits the screen (right %s of %s)" % (name, st.get("right"), vw))
            shots["%s-model-spx" % name] = page.screenshot(type="jpeg", quality=65)
            if not phone:
                # a real press on a study box, then a level change: the model reruns and counts two models tried
                try:
                    page.click("#jh-pv [data-stdy=gx]", timeout=8000)
                    st2 = ready(page)
                    check("gx" in (st2.get("ticked") or []) and st2.get("ready") == "1", "desktop: ticking 50/200 reruns the model (%s, %s)" % (st2.get("ticked"), st2.get("verdict")))
                    page.select_option("#jh-pv select[data-pvk='model.level']", "0", timeout=8000)
                    st3 = ready(page)
                    note = " ".join(st3.get("notes") or [])
                    check("tried 3 models" in note, "desktop: the panel counts the models tried (%s)" % note[-260:])
                    r.log("desktop after changes: tiles %s verdict %s" % (st3.get("tiles"), st3.get("verdict")))
                    shots["desktop-model-changed"] = page.screenshot(type="jpeg", quality=65)
                except Exception as e:  # noqa: BLE001
                    check(False, "desktop: changing the model failed (%s)" % str(e)[:200])
                # the ranking with its two breadth rules
                safe_eval(page, "() => { window.jhProViews.open('rank'); return 1; }")
                st4 = ready(page)
                rows = st4.get("rows") or []
                ids = [x[0] for x in rows]
                check("bmco" in ids and "bp200" in ids and len(rows) >= 18, "desktop: the ranking holds the two breadth rules (%d rows)" % len(rows))
                for x in rows:
                    if x[0] in ("bh", "bmco", "bp200", "a200"):
                        r.log("rank row %s" % " | ".join(x))
                shots["desktop-rank-breadth"] = page.screenshot(type="jpeg", quality=65)
                safe_eval(page, "() => { window.jhProViews.close(); window.jhToggleIndicator('xbnhl', true); return 1; }")
                txt = ""
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    txt = safe_eval(page, "() => { const p = document.querySelector(\".osc[data-oid='xbnhl'] .osc-v\"); return p ? p.textContent : ''; }") or ""
                    if "as of" in txt:
                        break
                import re
                m = re.match(r"\s*([+\-\u2212]?\d+(?:\.\d+)?)", txt)
                check(bool(m) and "." not in m.group(1), "desktop: new highs minus new lows reads as a whole number (%s)" % txt[:160])
                shots["desktop-nhnl"] = page.screenshot(type="jpeg", quality=65)
                safe_eval(page, "() => { window.jhToggleIndicator('xbnhl', false); window.jhGoSymbol('NVDA'); return 1; }")
                okn = False
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    v = safe_eval(page, "() => ({s: window.jhGetView().symbol, n: (window.lastBars||[]).length})") or {}
                    if v.get("s") == "NVDA" and (v.get("n") or 0) > 100:
                        okn = True
                        break
                if check(okn, "desktop: NVDA loaded"):
                    safe_eval(page, "() => { window.jhProViews.open('model'); return 1; }")
                    st5 = ready(page)
                    check(st5.get("ready") == "1" and (st5.get("points") or 0) > 50, "desktop NVDA: the scoring model draws (%s)" % (st5.get("verdict") or st5.get("err")))
                    r.log("NVDA tiles %s" % st5.get("tiles"))
                    shots["desktop-model-nvda"] = page.screenshot(type="jpeg", quality=65)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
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
        r.fail("Scoring model batch: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Scoring model, breadth rules and readout live on desktop and phone")
