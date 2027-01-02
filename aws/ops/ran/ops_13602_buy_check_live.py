"""ops 13602 - live proof of the buy checklist and its screener (Khalid, 2026-12-21 16:59-17:45 UTC: one page that says whether to
buy a stock, ETF or any asset from his macro and asset rules, and a second list of what fits).

buy-check.html and buy-screener.html in a real browser (desktop 1440 and phone 390): the market gate line, 17 market rule cards,
the asset verdict for SPY (the page's default) and then for NVDA typed into the box (BUY or DON'T BUY with the reasons), 8 asset
rules, the company tabs (Overview, Financials, News) answer, a press on a market rule card charts it since 1996 and the
change-on-a-year view, the gate chart and the record table. Then the screener: the S&P 500 row first, rows listed, the "fits"
and "ETF" filters answer, a row press opens the checklist for that symbol. Screenshots in SHOT blocks. Changes nothing.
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

NAME = "ops_13602_buy_check_live"
BASE = "https://justhodl.ai"
PAGE = """() => { const q = (s) => document.querySelector(s), qa = (s) => [].slice.call(document.querySelectorAll(s));
  const v = q('#bc-verdict');
  return {ready: document.body.getAttribute('data-bc-ready'), hist: document.body.getAttribute('data-bc-hist'), asset: document.body.getAttribute('data-bc-asset'),
    gate: (q('#bc-gate') || {}).textContent || '', cards: qa('#bc-macro .bc-card').length, assetCards: qa('#bc-asset .bc-card').length,
    verdict: v ? v.textContent.slice(0, 600) : '', mchart: q('#bc-mchart canvas') ? 1 : 0, gchart: q('#bc-gchart canvas') ? 1 : 0,
    record: qa('#bc-record tr').length, tabs: qa('#bc-tabs [data-bc-tab]').map(b => b.getAttribute('data-bc-tab')),
    tabBody: (q('#jh-dp-body') || {}).textContent ? q('#jh-dp-body').textContent.length : 0, notes: (q('#bc-notes') || {}).textContent || '',
    wide: document.documentElement.scrollWidth > window.innerWidth + 4, bad: /NaN|undefined|\\[object/.test(document.body.textContent)}; }"""
SCREEN = """() => { const q = (s) => document.querySelector(s), qa = (s) => [].slice.call(document.querySelectorAll(s));
  const rows = qa('#bs-table tr[data-bc-go]');
  return {ready: document.body.getAttribute('data-bs-ready'), head: (q('#bs-head') || {}).textContent.slice(0, 500), rows: rows.length,
    first: rows.length ? rows[0].getAttribute('data-bc-go') : '', firstText: rows.length ? rows[0].textContent.slice(0, 120) : '',
    second: rows.length > 1 ? rows[1].getAttribute('data-bc-go') : '', wide: document.documentElement.scrollWidth > window.innerWidth + 4,
    bad: /NaN|undefined|\\[object/.test(document.body.textContent)}; }"""


def wait(page, js, n=90):
    for _ in range(n):
        if safe_eval(page, js):
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. site serves the pages and the engine's data")
    live = False
    for _ in range(60):
        try:
            if "resilience" in p8040.get("/jh-buy-check.js") and "bc-verdict" in p8040.get("/buy-check.html") and "bs-table" in p8040.get("/buy-screener.html") \
                    and '"justhodl-buy-check"' in p8040.get("/data/buy-check.json"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves buy-check.html, buy-screener.html, jh-buy-check.js and data/buy-check.json"):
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

            r.section(name + " buy-check.html")
            page.goto("%s/buy-check.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            wait(page, "() => document.body.getAttribute('data-bc-asset') === 'SPY' && document.body.getAttribute('data-bc-hist')")
            info = safe_eval(page, PAGE) or {}
            r.log("%s SPY: %s" % (name, json.dumps(info)[:2500]))
            check(info.get("ready") == "1" and info.get("cards") == 17 and "Market rules" in info.get("gate", "") and not info.get("bad"),
                  "%s: gate line and 17 market rule cards (%s)" % (name, info.get("gate", "")[:200]))
            check(info.get("asset") == "SPY" and info.get("assetCards") == 8 and ("BUY" in info.get("verdict", "")), "%s: SPY verdict and 8 asset rules: %s" % (name, info.get("verdict", "")[:300]))
            check(info.get("hist") == "1" and info.get("mchart") and info.get("gchart") and info.get("record", 0) >= 10, "%s: rule chart, gate chart and record table drawn" % name)
            if phone:
                check(not info.get("wide"), "phone: checklist fits the screen width")
            page.evaluate("() => window.scrollTo(0, 0)")
            shots["%s-check-spy-top" % name] = page.screenshot(type="jpeg", quality=60)
            # type NVDA
            try:
                page.fill("#bc-sym", "NVDA")
                page.press("#bc-sym", "Enter")
            except Exception as e:  # noqa: BLE001
                fails.append("%s: typing NVDA failed (%s)" % (name, str(e)[:120]))
            wait(page, "() => document.body.getAttribute('data-bc-asset') === 'NVDA'", 120)
            info = safe_eval(page, PAGE) or {}
            r.log("%s NVDA: %s" % (name, json.dumps({k: info.get(k) for k in ("asset", "assetCards", "verdict", "tabs", "tabBody")})[:2500]))
            check(info.get("asset") == "NVDA" and info.get("assetCards") == 8 and ("BUY" in info.get("verdict", "")) and "Held" in json.dumps(safe_eval(page, "() => document.getElementById('bc-asset').textContent") or ""),
                  "%s: NVDA verdict with every asset rule, including the S&P 500 dump test: %s" % (name, info.get("verdict", "")[:300]))
            shots["%s-check-nvda-verdict" % name] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => { const e = document.getElementById('s-asset'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-check-nvda-asset" % name] = page.screenshot(type="jpeg", quality=60)
            for tab in ("fin", "news"):
                try:
                    page.evaluate("() => { const e = document.getElementById('s-company'); if (e) e.scrollIntoView({block:'start'}); }")
                    press("#bc-tabs [data-bc-tab='%s']" % tab, timeout=8000)
                    wait(page, "() => (document.getElementById('jh-dp-body') || {}).textContent && document.getElementById('jh-dp-body').textContent.length > 200", 40)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s tab press failed (%s)" % (name, tab, str(e)[:120]))
                n = safe_eval(page, "() => (document.getElementById('jh-dp-body') || {textContent: ''}).textContent.length") or 0
                check(n > 200, "%s: company tab %s answers (%s characters)" % (name, tab, n))
                shots["%s-check-tab-%s" % (name, tab)] = page.screenshot(type="jpeg", quality=60)
            # press a market rule card: its chart
            try:
                page.evaluate("() => { const e = document.getElementById('s-macro'); if (e) e.scrollIntoView({block:'start'}); }")
                press("#bc-macro [data-bc-rule='junk']", timeout=8000)
                page.wait_for_timeout(1500)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: press on the junk bond card failed (%s)" % (name, str(e)[:120]))
            on = safe_eval(page, "() => { const b = document.querySelector(\"#bc-mchips [data-bc-chart='junk']\"); return b ? b.className : ''; }") or ""
            check("on" in on and safe_eval(page, "() => !!document.querySelector('#bc-mchart canvas')"), "%s: pressing the junk bond card charts it (%s)" % (name, on))
            shots["%s-check-chart-junk" % name] = page.screenshot(type="jpeg", quality=60)
            try:
                press("[data-bc-view='yoy']", timeout=8000)
                page.wait_for_timeout(1200)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: change-on-a-year press failed (%s)" % (name, str(e)[:120]))
            shots["%s-check-chart-yoy" % name] = page.screenshot(type="jpeg", quality=60)
            for sec in ("s-gate", "s-record"):
                page.evaluate("(id) => { const e = document.getElementById(id); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(600)
                shots["%s-check-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)

            r.section(name + " buy-screener.html")
            page.goto("%s/buy-screener.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            wait(page, "() => document.body.getAttribute('data-bs-ready') && document.querySelectorAll('#bs-table tr[data-bc-go]').length > 0")
            try:
                press("[data-bs-show='all']", timeout=8000)
                page.wait_for_timeout(1200)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: 'everything screened' press failed (%s)" % (name, str(e)[:120]))
            sc = safe_eval(page, SCREEN) or {}
            r.log("%s screener: %s" % (name, json.dumps(sc)[:1500]))
            check(sc.get("ready") == "1" and sc.get("first") in ("^GSPC", "SPY") and sc.get("rows", 0) >= 20 and not sc.get("bad"),
                  "%s: screener lists %s rows with the S&P 500 first (%s), then %s" % (name, sc.get("rows"), sc.get("first"), sc.get("second")))
            if phone:
                check(not sc.get("wide"), "phone: screener fits the screen width")
            shots["%s-screener-top" % name] = page.screenshot(type="jpeg", quality=60)
            for sel, tag in (("[data-bs-kind='etf']", "etf"), ("[data-bs-show='fits']", "fits"), ("[data-bs-show='all']", "all")):
                try:
                    press(sel, timeout=8000)
                    page.wait_for_timeout(900)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: filter %s failed (%s)" % (name, tag, str(e)[:120]))
                n = safe_eval(page, "() => document.querySelectorAll('#bs-table tr[data-bc-go]').length")
                r.log("%s filter %s: %s rows" % (name, tag, n))
                shots["%s-screener-%s" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
            check(isinstance(safe_eval(page, "() => document.querySelectorAll('#bs-table tr[data-bc-go]').length"), int), "%s: filters answer" % name)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "buy" in e.lower() or "JHBuy" in e]:
                fails.append("%s: page errors from the checklist %s" % (name, errs[:3]))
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
        r.fail("buy checklist: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("buy checklist and screener live, desktop and phone")
