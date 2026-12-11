#!/usr/bin/env python3
"""ops 7447 - read only, re-runnable: the smart money footprints on the live site, in a real browser.

Khalid, 2026-12-11 18:41 UTC: "Audit my system and add anything thats necessary to track smart money. Buying and
selling and accumulation ... add whatever necessary to smart money foot prints."

  1. the site serves the new page and its script (waits for the Pages deploy)
  2. smart-money-footprints.html: the date line, the market tiles against the engine's document, index futures, the
     history, every board (a click on each tab), sectors, every stock (a sort and a filter), a click on a ticker opens
     its footprints with each leg and what it saw; ?t=NVDA opens NVDA directly; nothing off the side; a phone's width
  3. chart.html?s=NVDA: the Smart money button sits right after Institutional money, opens the page in the chart's
     workspace, and the page offers the chart's symbol
  4. no script error anywhere

Screenshots are kept in the report (SHOT blocks) to be LOOKED at. Nothing is written, nothing is invoked. The sign-in
held in the browser is made up (no account is touched).
"""
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7447_smart_money_footprints_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const cot = [...document.querySelectorAll('#fp-market table tbody tr')].map(r => r.innerText.replace(/\\s+/g, ' ').trim()); const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { asof: t('fp-asof'), tiles: [...document.querySelectorAll('#fp-market .fp-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    cot: n('#fp-market table tbody tr'), cot0: cot[0] || null, hist: n('#fp-history polyline'), histNote: t('fp-history'),
    tabs: [...document.querySelectorAll('#fp-boards .fp-tab')].map(b => b.innerText.replace(/\\s+/g, ' ').trim() + (b.classList.contains('on') ? ' (on)' : '')),
    boardRows: n('#fp-boards tbody tr'), board0: ((document.querySelector('#fp-boards tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    sectors: n('#fp-sectors tbody tr'), sector0: ((document.querySelector('#fp-sectors tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    allRows: n('#fp-all tbody tr'), allCount: ((document.querySelector('#fp-all .fp-count') || {}).innerText || ''), all0: ((document.querySelector('#fp-all tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    stock: ((document.querySelector('#fp-stock h2') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), legRows: n('#fp-stock tbody tr'), bars: n('#fp-stock .fp-bar i'),
    stockText: (t('fp-stock') || '').slice(0, 900), about: n('#fp-about tbody tr'), chip: (document.getElementById('fp-from-chart') || {}).hidden === false ? document.getElementById('fp-from-chart').innerText : null,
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

        r.heading("ops 7447 - the smart money footprints on the live site, in a real browser (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-footprints.json")["Body"].read())
        m = doc["market"]
        r.log("the engine's document: as of %s, made %s; %s stocks; buying %s%%, selling %s%% of companies over $1B"
              % (doc["as_of"], doc["generated_at"][:19], m["footprints"]["stocks"], m["footprints"]["buying_share_pct"], m["footprints"]["selling_share_pct"]))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(40):
            try:
                html, js = fetch(BASE + "/smart-money-footprints.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/jh-smart-money-footprints.js?v=20261211d&t=%d" % (time.time() * 1000))
                eng = fetch(BASE + "/jh-chart-engine.js?t=%d" % (time.time() * 1000))
                if 'id="fp-find"' in html and "v=20261211d" in html and "c.who" in js and "btn-smfp" in eng:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves smart-money-footprints.html, its script, and the chart engine with the Smart money button"):
            r.kv(status="RED")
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

            def until(page, test, tries=30, step=500):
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
            page.goto("%s/smart-money-footprints.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("tiles") and x.get("allRows") and x.get("boardRows"))
            r.log("date line: %s" % x.get("asof"))
            check(doc["as_of"] in (x.get("asof") or ""), "the date line names the engine's bank close %s" % doc["as_of"])
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            want = "%.0f%%" % m["footprints"]["buying_share_pct"]
            check(len(x.get("tiles") or []) == 9 and want in (x.get("tiles") or [""])[0], "nine market tiles; the first shows the engine's buying share %s" % want)
            check(x.get("cot") == len(m.get("cot") or []), "index futures positioning: %s rows, the engine has %s" % (x.get("cot"), len(m.get("cot") or [])))
            check("object Object" not in " ".join(x.get("tiles") or []) and "p\u2014" not in (x.get("cot0") or "") and "percentile" in (x.get("cot0") or ""), "every tile and futures row reads in words: %s" % x.get("cot0"))
            r.log("history: %s lines; %s" % (x.get("hist"), (x.get("histNote") or "")[:200]))
            check(x.get("boardRows") == len(doc["boards"]["buying"]) and x["board0"].startswith(doc["boards"]["buying"][0]["t"]),
                  "the Buying board: %s rows, first %s" % (x.get("boardRows"), x.get("board0")[:160]))
            check(x.get("sectors") == len(doc["sectors"]), "sectors: %s rows; first %s" % (x.get("sectors"), x.get("sector0")))
            check(x.get("allRows") == 200 and str(m["footprints"]["stocks"]) in (x.get("allCount") or ""), "every stock: 200 rows drawn; %s" % x.get("allCount"))
            check((x.get("about") or 0) >= 8, "how it is built: %s sources listed" % x.get("about"))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "1-top")
            snap(page, "2-boards", "#fp-boards")
            seen = []
            for key in ("selling", "confluence_buying", "insider_buying", "tape_accumulation", "tape_distribution"):
                page.click('[data-fp-board="%s"]' % key)
                page.wait_for_timeout(300)
                y = look(page)
                seen.append((key, y.get("boardRows"), len(doc["boards"].get(key) or [])))
            check(all(a == b for _, a, b in seen), "each board tab draws its rows: %s" % seen)
            snap(page, "3-tape-distribution", "#fp-boards")
            page.click('[data-fp-sort="score"]')
            page.wait_for_timeout(500)
            y = look(page)
            r.log("sorted by footprint: first row %s" % y.get("all0")[:160])
            page.fill("#fp-filter", "Technology")
            page.wait_for_timeout(700)
            y = look(page)
            check(0 < (y.get("allRows") or 0) <= 200 and "Technology" in y.get("all0", ""), "the filter keeps Technology: %s; first %s" % (y.get("allCount"), y.get("all0")[:120]))
            snap(page, "4-every-stock", "#fp-all")
            pick = doc["boards"]["buying"][0]["t"]
            page.click('[data-fp-board="buying"]')
            page.wait_for_timeout(300)
            page.click('#fp-boards [data-fp-t="%s"]' % pick)
            y = until(page, lambda y: y.get("legRows"))
            check(y.get("stock", "").startswith(pick) and (y.get("legRows") or 0) >= 3 and y.get("bars"), "a click on %s opens its footprints: %s; %s legs" % (pick, y.get("stock")[:120], y.get("legRows")))
            r.log("   %s" % y.get("stockText")[:900])
            snap(page, "5-stock-%s" % pick, "#fp-stock")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))

            page.goto("%s/smart-money-footprints.html?t=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("stock"))
            nv = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-footprints/t/NVDA.json")["Body"].read())
            check(y.get("stock", "").startswith("NVDA") and ("%+d" % round(nv["score"])).replace("+0", "0") in y.get("stockText", "").replace("−", "-"),
                  "?t=NVDA opens NVDA: footprint %s %s; %s legs" % (nv["score"], nv["verdict"], y.get("legRows")))
            r.log("   %s" % y.get("stockText")[:900])
            snap(page, "6-nvda", "#fp-stock")
            ctx.close()

            r.section("3. the chart's Smart money button")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/chart.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if page.evaluate("() => !!document.getElementById('btn-smfp')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-smfp" in order and order.index("btn-smfp") == order.index("btn-instm") + 1, "the Smart money button sits right after Institutional money (%d desk buttons)" % len(order))
            page.wait_for_timeout(2500)
            page.evaluate("() => { const b = document.getElementById('btn-smfp'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            page.wait_for_timeout(1500)
            src = page.evaluate("() => { const f = document.querySelector('#ws-overlay iframe'); return f ? f.getAttribute('src') : null; }")
            check(src and "smart-money-footprints.html" in src, "the button opens the page in the chart's workspace (%s)" % src)
            frame = next((f for f in page.frames if "smart-money-footprints" in (f.url or "")), None)
            chip = None
            if frame:
                for _ in range(30):
                    try:
                        chip = frame.evaluate("() => { const c = document.getElementById('fp-from-chart'); return c && !c.hidden ? c.innerText : null; }")
                        rows = frame.evaluate("() => document.querySelectorAll('#fp-boards tbody tr').length")
                    except Exception:  # noqa: BLE001
                        chip, rows = None, 0
                    if rows:
                        break
                    page.wait_for_timeout(500)
                r.log("inside the workspace: chip %r; board rows %s" % (chip, rows))
            check(frame is not None and chip and "NVDA" in chip, "inside the chart the page offers the chart's symbol: %r" % chip)
            snap(page, "7-chart-workspace")
            check(not errs2, "no script error on the chart%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/smart-money-footprints.html?t=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("tiles") and y.get("stock"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px); tables scroll inside their own box" % y.get("wide"))
            snap(page, "8-phone", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), as_of=doc["as_of"], screenshots=len(shots))
        if not fails:
            r.ok("the smart money footprints work on the live site: %s/smart-money-footprints.html" % BASE)


if __name__ == "__main__":
    main()
