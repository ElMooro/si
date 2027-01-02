#!/usr/bin/env python3
"""ops 7544 - read only, re-runnable: the strong vs weak industries page on the live site, in a real browser.

Khalid, 2026-12-12: "build an engine for Strong ve weak industries ... Always i wabt the leaders at the top of tables and sp500
at top in every data sorted out"

  0. the engine's reading in the bucket (and the graded signals it logged)
  1. the site serves industry-cycle.html, its script and the chart engine with the Industries button
  2. industry-cycle.html: the S&P 500 and all manufacturing first in both tables, then industries ordered by the boom or
     bust score; tiles, strength grid, charts (each span, picking an industry), the back test, method, sources; nothing off
     the side; no script error
  3. chart.html: the Industries button sits right after Korea chips and opens the page in the chart's workspace
  4. a phone's width

Screenshots are kept in the report (SHOT blocks) to be looked at. Nothing is written, nothing is invoked.
"""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7544_industry_cycle_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const keys = s => [...document.querySelectorAll(s + ' tbody tr[data-ic-key]')].map(r => r.getAttribute('data-ic-key'));
  const scores = s => [...document.querySelectorAll(s + ' tbody tr[data-ic-key]:not(.ic-pin)')].map(r => parseFloat((r.children[2] || {}).innerText));
  return { status: t('ic-status'), tiles: [...document.querySelectorAll('#ic-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    mfgKeys: keys('#ic-mfg'), otherKeys: keys('#ic-other'), mfgScores: scores('#ic-mfg'), otherScores: scores('#ic-other'),
    row1: ((document.querySelector('#ic-mfg tbody tr:nth-child(3)') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    grid: n('#ic-grid tbody tr'), heat: n('#ic-grid td.ic-heat'), pick: (document.getElementById('ic-pick') || {}).value, options: n('#ic-pick option'),
    one: n('#ic-chart-one svg polyline'), mfg: n('#ic-chart-mfg svg polyline'), tide: n('#ic-chart-tide svg polyline'), oneTitle: t('ic-chart-one-title'),
    test: (t('ic-test') || '').slice(0, 900), testRows: n('#ic-test tbody tr'), method: (t('ic-method') || '').slice(0, 300), sources: (t('ic-sources') || '').slice(0, 600),
    spans: [...document.querySelectorAll('[data-mc-span]')].map(b => b.getAttribute('data-mc-span') + (b.getAttribute('aria-pressed') === 'true' ? '*' : '')),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7544 - the strong vs weak industries page on the live site, in a real browser (read only)")
        raw = s3.get_object(Bucket=BUCKET, Key="data/industry-cycle.json")["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        lead = sorted(doc["manufacturing"], key=lambda x: -(x.get("forward_score") or -1))[0]
        r.section("0. the engine's reading")
        r.log("data month %s, built %s; leader %s %s; headline %s" % (doc["data_month"], str(doc.get("generated_at"))[:19], lead["name"], lead.get("forward_score"), json.dumps(doc.get("headline"))[:500]))
        try:
            st = json.loads(s3.get_object(Bucket=BUCKET, Key="data/industry-cycle/_state.json")["Body"].read())
            r.log("engine state: %s" % json.dumps(st)[:400])
        except Exception as e:  # noqa: BLE001
            r.log("engine state not read: %s" % e)
        try:
            from boto3.dynamodb.conditions import Attr
            tables = [t for t in boto3.client("dynamodb", region_name="us-east-1").list_tables().get("TableNames", []) if "signal" in t.lower()]
            r.log("signal tables: %s" % tables[:8])
            for tn in tables:
                if tn.lower() not in ("justhodl-signals", "justhodl_signals"):
                    continue
                tb = boto3.resource("dynamodb", region_name="us-east-1").Table(tn)
                got, kw = [], {"FilterExpression": Attr("signal_type").eq("industry_cycle")}
                for _ in range(40):
                    resp = tb.scan(**kw)
                    got += resp.get("Items", [])
                    if "LastEvaluatedKey" not in resp:
                        break
                    kw["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
                r.log("graded signals industry_cycle in %s: %d %s" % (tn, len(got), [(g.get("ticker"), g.get("direction"), str(g.get("logged_at") or g.get("timestamp"))[:16]) for g in got][:10]))
        except Exception as e:  # noqa: BLE001
            r.log("signals not read: %s" % e)

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/industry-cycle.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-industry-cycle\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-industry-cycle.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                eng = fetch(BASE + "/jh-chart-engine.js?t=%d" % (time.time() * 1000))
                if 'id="ic-host"' in html and "JHIndustryCycle" in js and "btn-indc" in eng:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves industry-cycle.html, its script, and the chart engine with the Industries button"):
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, test, tries=40, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel=None, quality=60):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(400)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. the page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/industry-cycle.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("mfgKeys") and x.get("otherKeys") and x.get("one"))
            r.log("status: %s" % (x.get("status") or "")[:500])
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            check(len(x.get("tiles") or []) >= 4 and (x.get("tiles") or [""])[0].startswith("S&P 500"), "%d tiles, the S&P 500 first" % len(x.get("tiles") or []))
            mk, ok_ = x.get("mfgKeys") or [], x.get("otherKeys") or []
            check(mk[:3] == ["sp500", "all_manufacturing", lead["key"]], "manufacturing table: S&P 500, all manufacturing, then the leader (%s): %s" % (lead["name"], mk[:4]))
            check(ok_[:1] == ["sp500"], "other industries table: S&P 500 first: %s" % ok_[:3])
            for k in ("mfgScores", "otherScores"):
                s = [v for v in x.get(k) or [] if v == v]
                check(len(s) >= 10 and s == sorted(s, reverse=True), "%s: %d industries, leaders first (%s ... %s)" % (k, len(s), s[:3], s[-2:]))
            r.log("first industry row: %s" % (x.get("row1") or "")[:400])
            check((x.get("grid") or 0) >= 30 and (x.get("heat") or 0) >= 150, "strength grid: %s rows, %s cells" % (x.get("grid"), x.get("heat")))
            check(x.get("one") and x.get("mfg") and x.get("tide"), "charts drawn: %s (%s lines), all manufacturing %s, regional Fed %s" % (x.get("oneTitle"), x.get("one"), x.get("mfg"), x.get("tide")))
            check((x.get("testRows") or 0) >= 20 and "chosen" in (x.get("test") or ""), "the back test: %s rows; %s" % (x.get("testRows"), (x.get("test") or "")[:300]))
            check("census.gov" in fetch(BASE + "/industry-cycle.html").lower() or "Census" in (x.get("sources") or ""), "sources: %s" % (x.get("sources") or "")[:300])
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "1-top")
            snap(page, "2-manufacturing", "#s-mfg")
            snap(page, "3-other", "#s-other")
            snap(page, "4-grid", "#s-grid")
            seen = []
            for sp in ("5", "all", "10"):
                page.click('[data-mc-span="%s"]' % sp)
                page.wait_for_timeout(500)
                y = look(page)
                seen.append((sp, y.get("one"), y.get("spans")))
            check(all(w for _, w, _ in seen), "each span redraws the charts: %s" % seen)
            last = (x.get("mfgKeys") or [""])[-1]
            page.select_option("#ic-pick", last)
            page.wait_for_timeout(600)
            y = look(page)
            check(y.get("pick") == last and y.get("one"), "picking %s redraws its chart: %s" % (last, y.get("oneTitle")))
            snap(page, "5-charts", "#s-charts")
            snap(page, "6-test", "#s-test")
            snap(page, "7-sources", "#s-sources")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. the chart's Industries button")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if page.evaluate("() => !!document.getElementById('btn-indc')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-indc" in order and order.index("btn-indc") == order.index("btn-kor") + 1, "the Industries button sits right after Korea chips (%d desk buttons)" % len(order))
            page.wait_for_timeout(2500)
            page.evaluate("() => { const b = document.getElementById('btn-indc'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            page.wait_for_timeout(1500)
            src = page.evaluate("() => { const f = document.querySelector('#ws-overlay iframe'); return f ? f.getAttribute('src') : null; }")
            check(src and "industry-cycle.html" in src, "the button opens the page in the chart's workspace (%s)" % src)
            frame = next((f for f in page.frames if "industry-cycle" in (f.url or "")), None)
            inside = None
            if frame:
                for _ in range(40):
                    try:
                        inside = frame.evaluate("() => ({ rows: document.querySelectorAll('#ic-mfg tbody tr').length, first: (document.querySelector('#ic-mfg tbody tr') || {}).getAttribute ? document.querySelector('#ic-mfg tbody tr').getAttribute('data-ic-key') : null })")
                    except Exception:  # noqa: BLE001
                        inside = None
                    if inside and inside.get("rows"):
                        break
                    page.wait_for_timeout(500)
            check(inside and inside.get("rows") and inside.get("first") == "sp500", "inside the chart the page draws, the S&P 500 first: %s" % inside)
            snap(page, "8-chart-workspace")
            check(not errs2, "no script error on the chart%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/industry-cycle.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("mfgKeys") and y.get("one"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px; tables scroll inside their boxes)" % y.get("wide"))
            snap(page, "9-phone", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), month=doc["data_month"], screenshots=len(shots))
        if not fails:
            r.ok("the strong vs weak industries page works on the live site: %s/industry-cycle.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
