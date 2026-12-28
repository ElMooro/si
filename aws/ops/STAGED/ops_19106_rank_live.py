"""ops 19106 - live proof of the strategy ranking (jh-chart-btst.js, view "rank" in jh-chart-proviews 1.1.0, GO RANK; Khalid 2026-12-28
14:18 UTC "Keep adding popular charting features and charting tools from other high end platforms such as bloomberg"): opened from the
chart's Analysis menu by a real press on desktop (S&P 500 and NVDA) and from GO on a phone. Screenshots in SHOT blocks. Changes nothing."""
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

NAME = "ops_19106_rank_live"
BASE = "https://justhodl.ai"
READ = """() => { const p = document.getElementById('jh-pv'); if (!p) return {open: false};
  const rows = [].slice.call(p.querySelectorAll('table[data-rank] tr[data-rule]')).map(tr => [tr.getAttribute('data-rule')].concat([].slice.call(tr.children).slice(0, 10).map(td => td.textContent)));
  const r = p.getBoundingClientRect();
  return {open: true, view: p.getAttribute('data-view'), ready: p.getAttribute('data-ready'), rows: rows, tiles: [].slice.call(p.querySelectorAll('.pvtile')).map(t => t.textContent),
    canvas: !!p.querySelector('canvas'), w: Math.round(r.width), right: Math.round(r.right), vw: window.innerWidth, err: p.getAttribute('data-ready') === 'err' ? p.textContent.slice(0, 200) : ''}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(60):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.jhProViews && window.jhChartMenu)") is True:
            page.wait_for_timeout(2000)
            return True
        page.wait_for_timeout(1000)
    return False


def ready(page):
    for _ in range(90):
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
            if "Strategy ranking (BTST)" in p8040.get("/jh-chart-proviews.js") and "JHBtst" in p8040.get("/jh-chart-btst.js?v=20261228"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "jh-chart-proviews 1.1.0 and jh-chart-btst.js are live"):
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
            if not phone:
                # a real press: open the Analysis menu, then press Strategy ranking
                safe_eval(page, "() => { const a = document.querySelector('#legend .leg-dia') || document.body; window.jhChartMenu(a); return 1; }")
                page.wait_for_timeout(800)
                try:
                    page.click("#chartm [data-pv=rank]", timeout=8000)
                except Exception as e:  # noqa: BLE001
                    check(False, "desktop: press on Strategy ranking failed (%s)" % str(e)[:200])
            else:
                safe_eval(page, "() => { if (window.jhBbGo && window.jhBbGo.run) window.jhBbGo.run('RANK', window.jhGetView().symbol); else window.jhProViews.open('rank'); return 1; }")
            st = ready(page)
            rows = st.get("rows") or []
            check(st.get("view") == "rank" and st.get("ready") == "1", "%s: the ranking opens and finishes (%s)" % (name, st.get("err") or st.get("ready")))
            check(len(rows) >= 16 and any(x[0] == "bh" for x in rows), "%s: %d rows, buy and hold among them" % (name, len(rows)))
            check(st.get("canvas") is True, "%s: equity curves drawn" % name)
            if phone:
                check(st.get("right", 9999) <= vw + 1, "%s: the panel fits the screen (right %s of %s)" % (name, st.get("right"), vw))
            for x in rows[:20]:
                r.log("%s row %s" % (name, " | ".join(x)))
            r.log("%s tiles %s" % (name, st.get("tiles")))
            shots["%s-rank-spx" % name] = page.screenshot(type="jpeg", quality=65)
            if not phone:
                # rank by Sharpe through the column header, then a stock with the S&P 500 row on top
                try:
                    page.click("#jh-pv th[data-rs=sharpe]", timeout=8000)
                    st2 = ready(page)
                    sh = [x for x in (st2.get("rows") or []) if x[0] not in ("spx",)]
                    vals = [float(x[5]) for x in sh if x[5] not in ("-", "")]
                    check(vals == sorted(vals, reverse=True) and len(vals) >= 15, "desktop: rank by Sharpe sorts the rows (%s)" % vals[:6])
                except Exception as e:  # noqa: BLE001
                    check(False, "desktop: sort by Sharpe failed (%s)" % str(e)[:200])
                safe_eval(page, "() => { window.jhProViews.close(); window.jhGoSymbol('NVDA'); return 1; }")
                okn = False
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    v = safe_eval(page, "() => ({s: window.jhGetView().symbol, n: (window.lastBars||[]).length})") or {}
                    if v.get("s") == "NVDA" and (v.get("n") or 0) > 100:
                        okn = True
                        break
                if check(okn, "desktop: NVDA loaded"):
                    safe_eval(page, "() => { window.jhProViews.open('rank'); return 1; }")
                    st3 = ready(page)
                    rows3 = st3.get("rows") or []
                    check(st3.get("ready") == "1" and rows3 and rows3[0][0] == "spx", "desktop NVDA: the S&P 500's own buy and hold sits on top (%s)" % (rows3[0][:3] if rows3 else None))
                    for x in rows3[:6]:
                        r.log("NVDA row %s" % " | ".join(x))
                    shots["desktop-rank-nvda"] = page.screenshot(type="jpeg", quality=65)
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
        r.fail("Strategy ranking: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("Strategy ranking live: Analysis menu press, sort, S&P 500 row on a stock, phone")
