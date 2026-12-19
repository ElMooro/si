"""ops 11402 - live proof of the hedge fund picking models (Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and
institutional investors tools to pick up stock and etfs and different asset classes").

pick-models.html in a real browser (desktop 1440 and phone 390): status, today's tiles, the scorecard of 17 models (edge first,
S&P 500 benchmark row on top, record on hover), a press on a scorecard row charts that model (growth of $1 since 1996, then
the change-on-a-year view), year bars, the stock table (S&P 500 first, leaders first, a column press keeps the S&P 500 on
top, "show all" loads every member), the ETF, country, commodity and bond tables each starting with the S&P 500. Then
chart.html on AAPL: the Picks icon on the Quant line (record on hover), a real press turns the pane on, the readout gives
the stock's ranks and the hover the blends' records; on SPY the pane says it ranks S&P 500 members. Screenshots in SHOT
blocks. Changes nothing.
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

NAME = "ops_11402_pick_models_live"
BASE = "https://justhodl.ai"
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
PAGE = """() => { const q = (s) => document.querySelector(s), qa = (s) => [].slice.call(document.querySelectorAll(s));
  const st = qa('#pm-stocks tbody tr'), sc = qa('#pm-score tbody tr[data-id]');
  const firstOf = (id) => { const r = qa('#' + id + ' tbody tr'); return r.length ? r[0].textContent.slice(0, 40) : ''; };
  return {ready: document.body.getAttribute('data-pm-ready'), status: (q('#pm-status') || {}).textContent || '',
    tiles: qa('#pm-today .pm-tile').length, models: sc.length, bench: (qa('#pm-score tbody tr')[0] || {}).className || '',
    firstModel: sc.length ? sc[0].getAttribute('data-id') : '', tip: sc.length ? /2011-2026/.test(sc[0].title || '') : false,
    groups: qa('#pm-score tr.grp').map(x => x.textContent), stockFirst: st.length ? st[0].getAttribute('data-sym') : '',
    stockSecond: st.length > 1 ? st[1].getAttribute('data-sym') : '', stocks: st.length,
    chart: q('#pm-chart canvas') ? 1 : 0, years: qa('#pm-years .pm-yr').length, title: (q('#pm-chart-title') || {}).textContent || '',
    sector: firstOf('pm-sector'), country: firstOf('pm-country'), commodity: firstOf('pm-commodity'), bond: firstOf('pm-bond'),
    gem: (q('#pm-gem') || {}).textContent || '', wide: document.documentElement.scrollWidth > window.innerWidth + 4,
    bad: /NaN|undefined/.test(document.body.textContent)}; }"""


def wait_chart(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.pickSym && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid):
    p = None
    for _ in range(45):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"] and "2011-2026" in (p.get("tip") or ""):
            break
        page.wait_for_timeout(1000)
    return p


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the new files and the engine's data")
    live = False
    for _ in range(60):
        try:
            if 'VERSION="1.2.0"' in p8040.get("/jh-chart-quant.js") and '{id:"xpick",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.2"' in p8040.get("/jh-fred-ui.js") and 'pm-stocks' in p8040.get("/pick-models.html") \
                    and '"justhodl-pick-models"' in p8040.get("/data/pick-models.json"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves pick-models.html, jh-chart-quant.js 1.2.0, the engine entry, jh-fred-ui 1.5.2 and data/pick-models.json"):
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

            r.section(name + " pick-models.html")
            page.goto("%s/pick-models.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-pm-ready') && document.querySelector('#pm-chart canvas')"):
                    break
                page.wait_for_timeout(1000)
            info = safe_eval(page, PAGE) or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:1500]))
            check(info.get("ready") == "1" and info.get("tiles") == 6 and info.get("models") == 17 and info.get("bench") == "bench" and info.get("tip")
                  and info.get("groups", [""])[0].startswith("Tested edge") and info.get("chart") and (info.get("years") or 0) >= 30 and not info.get("bad"),
                  "%s: page ready, 6 tiles, 17 models with the benchmark row first and edge group first (%s), chart and %s year bars" % (name, info.get("groups"), info.get("years")))
            check(info.get("stockFirst") == "SPY" and (info.get("stocks") or 0) >= 50, "%s: stock table starts with the S&P 500 then %s (%s rows)" % (name, info.get("stockSecond"), info.get("stocks")))
            check(all("S&P 500" in (info.get(k) or "") for k in ("sector", "country", "commodity", "bond")) and "Dual momentum holds" in (info.get("gem") or ""),
                  "%s: sector, country, commodity and bond tables each start with the S&P 500; dual momentum card shown" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            page.evaluate("() => window.scrollTo(0, 0)")
            shots["%s-page-top" % name] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => { const e = document.getElementById('s-score'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(500)
            shots["%s-page-score" % name] = page.screenshot(type="jpeg", quality=60)
            # press the bond model's scorecard row: the chart switches to it
            try:
                press("#pm-score tr[data-id='bond']", timeout=8000)
                page.wait_for_timeout(1500)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: press on the bond row failed (%s)" % (name, str(e)[:120]))
            t2 = safe_eval(page, "() => (document.getElementById('pm-chart-title') || {}).textContent || ''") or ""
            check(t2.startswith("Bond carry + value + momentum"), "%s: pressing a scorecard row charts that model (%s)" % (name, t2[:80]))
            shots["%s-page-chart-bond" % name] = page.screenshot(type="jpeg", quality=60)
            try:
                press("button[data-pm-view='yoy']", timeout=8000)
                page.wait_for_timeout(1200)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: change-on-a-year press failed (%s)" % (name, str(e)[:120]))
            on = safe_eval(page, "() => (document.querySelector('button[data-pm-view=\"yoy\"]') || {}).className || ''") or ""
            check("on" in on and safe_eval(page, "() => !!document.querySelector('#pm-chart canvas')"), "%s: change-on-a-year view drawn" % name)
            shots["%s-page-chart-yoy" % name] = page.screenshot(type="jpeg", quality=60)
            # sort the stock table by low beta: the S&P 500 stays first
            try:
                page.evaluate("() => { const e = document.getElementById('s-stocks'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#pm-stocks th[data-sort='lowbeta']", timeout=8000)
                page.wait_for_timeout(800)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: column press failed (%s)" % (name, str(e)[:120]))
            fs = safe_eval(page, "() => { const r = [].slice.call(document.querySelectorAll('#pm-stocks tbody tr')); return [r[0] && r[0].getAttribute('data-sym'), r[1] && r[1].getAttribute('data-sym'), r[1] && r[1].children[8] && r[1].children[8].textContent]; }") or []
            check(fs and fs[0] == "SPY", "%s: sorting by low beta keeps the S&P 500 first, then %s (low beta rank %s)" % (name, fs[1] if len(fs) > 1 else None, fs[2] if len(fs) > 2 else None))
            shots["%s-page-stocks" % name] = page.screenshot(type="jpeg", quality=60)
            try:
                press("#pm-all", timeout=8000)
                for _ in range(20):
                    page.wait_for_timeout(700)
                    if (safe_eval(page, "() => document.querySelectorAll('#pm-stocks tbody tr').length") or 0) > 400:
                        break
            except Exception as e:  # noqa: BLE001
                fails.append("%s: show all press failed (%s)" % (name, str(e)[:120]))
            n = safe_eval(page, "() => document.querySelectorAll('#pm-stocks tbody tr').length") or 0
            check(n > 450, "%s: show all lists every member (%s rows)" % (name, n))
            for sec in ("s-etf", "s-bond"):
                page.evaluate("(id) => { const e = document.getElementById(id); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)

            for sym, tag in (("AAPL", "aapl"), ("SPY", "spy")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait_chart(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                safe_eval(page, "() => window.jhToggleIndicator('xpick', false)")
                page.wait_for_timeout(1000)
                if tag == "aapl":
                    ic = safe_eval(page, "() => { const b = document.querySelector(\"#legend .jhfu-qt [data-q='ind:xpick']\"); return b ? {t: b.textContent, title: b.title} : null; }") or {}
                    check(ic.get("t") == "Picks" and "Tested since 1996" in (ic.get("title") or "") and "Verdict" in (ic.get("title") or ""), "%s: Picks icon on the Quant line with its record on hover" % name)
                    try:
                        press("#legend .jhfu-qt [data-q='ind:xpick']", timeout=8000)
                        page.wait_for_timeout(2000)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s: press on Picks failed (%s)" % (name, str(e)[:160]))
                    check(safe_eval(page, "() => window.jhIndicatorOn('xpick')") is True, "%s: pressing Picks turned the pane on" % name)
                else:
                    safe_eval(page, "() => window.jhToggleIndicator('xpick', true)")
                    page.wait_for_timeout(1500)
                p = read_pane(page, "xpick") or {}
                rd = p.get("read") or ""
                if tag == "aapl":
                    good = (rd.startswith("Picking models: value + momentum + quality") or (phone and rd.startswith("Picks "))) and p.get("canvas", 0) >= 1 and p.get("h", 0) >= 30
                else:
                    good = ("not ranked" in rd or "not an S&P 500 member" in rd)
                check(good and "2011-2026" in (p.get("tip") or "") and "NaN" not in rd, "%s %s: %s || %s" % (name, tag, rd[:240], (p.get("tip") or "").replace("\n", " | ")[:400]))
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xpick']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-chart-%s-picks" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                safe_eval(page, "() => window.jhToggleIndicator('xpick', false)")
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "pick" in e.lower() or "quant" in e.lower()]:
                fails.append("%s: page errors from the picking models %s" % (name, errs[:3]))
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
        r.fail("picking models: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("picking models live on pick-models.html and chart.html, desktop and phone")
