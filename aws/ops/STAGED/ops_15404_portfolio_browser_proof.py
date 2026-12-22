#!/usr/bin/env python3
"""ops 15404 - portfolio-engine.html on the live site in a real browser (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio").

Waits for the site to serve the page and for a published engine document whose model the page can run, then, at a desktop's and a phone's
width: every section drawn, S&P 500 first, his seven, a stock the engine does not carry added by name, the best weights found for that list,
a mix saved and reopened, scenarios and an own scenario, a suggested change tried, the past-data views. No NaN, nothing off the side, no
script error, and nothing but reads leaves the page. The sign-in held in the browser is made up; the sample mix lives in a throwaway
browser. Read-only. Screenshots go in the report (SHOT blocks).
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
NAME = "ops_15404_portfolio_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
DOC = "https://justhodl-dashboard-live.s3.amazonaws.com/data/portfolio-engine.json"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : ''; }, n = s => document.querySelectorAll(s).length,
  rows = s => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim().slice(0, 260));
  return { ready: document.body.getAttribute('data-po-ready'), test: document.body.getAttribute('data-po-test'), asof: t('po-asof'), market: t('po-market'), hold: rows('#po-hold .po-row:not(.po-head)'), total: t('po-total'), msg: t('po-msg'),
    say: t('po-say'), tiles: t('po-tiles'), compare: rows('#po-compare tbody tr'), sug: rows('#po-sug .po-pair'), wide: rows('#po-wide .po-pair'), sugsay: t('po-sugsay'), widesay: t('po-widesay'), ways: rows('#po-methods tbody tr'),
    scen: rows('#po-scen tbody tr'), scenCols: n('#po-scen thead th') - 1, replay: rows('#po-replay tbody tr'), ideas: rows('.po-idea'), hedge: n('#po-hedge tbody tr'), comp: rows('.po-co'), links: n('#po-links tbody tr'), verdict: t('po-verdict'),
    lines: n('#po-test path'), eras: rows('#po-eras tbody tr'), stack: n('#po-stack path'), fore: rows('#po-fore tbody tr'), wrong: n('#po-wrong tbody tr'), assume: n('#po-assume tbody tr'), src: t('po-src'), text: document.body.innerText,
    side: document.documentElement.scrollWidth - document.documentElement.clientWidth, store: localStorage.getItem('jh-portfolio-mix') }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url, raw=False):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        b = resp.read()
        return b if raw else b.decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. the site serves the page and a document it can run")
        ok, doc = False, None
        while time.time() - T0 < 25 * 60:
            try:
                html = fetch("%s/portfolio-engine.html?nocache=%d" % (BASE, time.time() * 1000))
                js = fetch("%s/jh-portfolio-engine.js?nocache=%d" % (BASE, time.time() * 1000))
                b = fetch(DOC + "?t=%d" % (time.time() * 1000), raw=True)
                doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                if "po-hold" in html and "end above" in js and isinstance(doc["cal"]["R"], list):
                    ok = True
                    break
                r.log("waiting: page %s, model %s" % ("po-hold" in html, type(doc["cal"]["R"]).__name__))
            except Exception as e:  # noqa: BLE001
                r.log("waiting: %s" % str(e)[:120])
            time.sleep(30)
        if not check(ok, "the site serves portfolio-engine.html, its script and data/portfolio-engine.json"):
            sys.exit(1)
        r.log("document %s, paths %s, test %s, notes %s" % (doc["generated_at"], doc["paths"], doc["test"], doc["notes"]))
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for name, vp, mob in (("desktop", {"width": 1440, "height": 1000}, False), ("phone", {"width": 390, "height": 844}, True)):
                r.section("2. " + name)
                ctx = browser.new_context(viewport=vp, user_agent=UA, is_mobile=mob, has_touch=mob, device_scale_factor=1.5 if mob else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs, sent = [], []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                page.on("request", lambda q, sent=sent: sent.append((q.method, q.url[:200], (q.post_data or "")[:300])))
                t = time.time()
                page.goto("%s/portfolio-engine.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)

                def until(test, tries=60, step=500, page=page):
                    x = {}
                    for _ in range(tries):
                        try:
                            x = page.evaluate(LOOK)
                            if test(x):
                                return x
                        except Exception:  # noqa: BLE001
                            pass
                        page.wait_for_timeout(step)
                    return x

                def snap(n, sel, page=page):
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(350)
                    shots["%s_%s" % (name, n)] = page.screenshot(type="jpeg", quality=62)

                def click(sel, page=page):
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.click(); }", sel)
                    page.wait_for_timeout(900)

                x = until(lambda x: x.get("ready") == "1" and x.get("test") == "1" and x.get("ideas") and x.get("scen"))
                r.log("drawn in %.1f s: %s" % (time.time() - t, x.get("asof")))
                if name == "desktop":
                    for k in ("market", "say", "tiles", "sugsay", "widesay", "verdict", "src"):
                        r.log("%s: %s" % (k, x.get(k)))
                    for k in ("hold", "compare", "sug", "wide", "ways", "scen", "replay", "ideas", "eras", "fore", "comp"):
                        for row in x.get(k) or []:
                            r.log("%s: %s" % (k, row))
                h = x.get("hold") or []
                check(len(h) == 7 and h[0].startswith("S&P 500"), "his seven, S&P 500 first: %d rows" % len(h))
                check(len(x.get("ways") or []) == 9 and (x.get("scenCols") or 0) == 7 and len(x.get("replay") or []) >= 8, "eight ways + S&P 500, 7 scenarios, %d past stretches" % len(x.get("replay") or []))
                check(len(x.get("ideas") or []) >= 3 and (x.get("hedge") or 0) >= 10 and len(x.get("comp") or []) == 3, "changes %d, hedges %s, coin companies %d" % (len(x.get("ideas") or []), x.get("hedge"), len(x.get("comp") or [])))
                check((x.get("lines") or 0) >= 4 and len(x.get("eras") or []) >= 20 and (x.get("stack") or 0) >= 5 and len(x.get("fore") or []) == 6, "past-data test drawn")
                bad = [w for w in ("NaN", "undefined", "object Object", "Infinity") if w in (x.get("text") or "")]
                check(not bad, "no broken numbers (%s)" % bad)
                check((x.get("side") or 0) <= 1, "nothing off the side (%s px)" % x.get("side"))
                for n, sel in (("1_mix", "#s-mine"), ("2_year", "#s-read"), ("3_weights", "#s-sug"), ("4_scenarios", "#s-scen"), ("5_changes", "#s-ideas"), ("6_companies", "#s-comp"), ("7_record", "#s-test")):
                    snap(n, sel)
                page.fill("#po-sym", "AAPL")
                click("#po-addbtn")
                x = until(lambda x: any(q.startswith("AAPL") and "%" in q and "reading" not in q for q in x.get("hold") or []), 40)
                row = [q for q in x.get("hold") or [] if q.startswith("AAPL")]
                check(bool(row) and "reading" not in row[0] and "$" in row[0], "a stock added by name: %s" % (row or x.get("msg")))
                page.fill("#po-cap", "30")
                page.evaluate("document.getElementById('po-cap').dispatchEvent(new Event('change',{bubbles:true}))")
                click("#po-opt")
                x = until(lambda x: "Weights set" in (x.get("msg") or ""), 60)
                check("Weights set" in (x.get("msg") or ""), "best weights for the list: %s | %s" % (x.get("msg"), x.get("total")))
                page.fill("#po-name", "Proof mix")
                click("#po-save")
                x = until(lambda x: "Saved" in (x.get("msg") or ""), 10)
                check("Proof mix" in (x.get("store") or ""), "saved in this browser: %s" % x.get("msg"))
                snap("8_own_mix", "#s-mine")
                click("button[data-idea='0']")
                click("button[data-view=yoy]")
                snap("9_change_on_a_year", "#s-test")
                click("button[data-view=years]")
                page.evaluate("document.querySelector('#s-scen details').open=true")
                click("#po-custgo")
                x = until(lambda x: x.get("scenCols") == 8, 10)
                check(x.get("scenCols") == 8, "an own scenario joins the table")
                snap("10_own_scenario", "#s-scen")
                page.reload(wait_until="domcontentloaded")
                x = until(lambda x: x.get("ready") == "1" and len(x.get("hold") or []) >= 1)
                check(any(q.startswith("AAPL") for q in x.get("hold") or []) or "Proof mix" in (x.get("text") or ""), "the saved mix comes back after a reload")
                leaks = [q for q in sent if q[0] != "GET" and ("jh-portfolio-mix" in q[2] or "Proof mix" in q[2] or '"folio"' in q[2]) and "/userdata/self" not in q[1]] + [q for q in sent if "Proof" in q[1]]
                check(not leaks, "the mix goes nowhere but the private account store (%d requests, %d not reads: %s)" % (len(sent), len([q for q in sent if q[0] != "GET"]), sorted({q[0] + " " + q[1].split("?")[0] for q in sent if q[0] != "GET"})[:6]))
                check(not errs, "no script errors (%s)" % errs[:4])
                ctx.close()
            browser.close()
        r.section("3. screenshots")
        for n, b in shots.items():
            r.log("SHOT %s %d" % (n, len(b)))
        out = ROOT / "lab" / "out"
        if out.parent.exists():
            out.mkdir(exist_ok=True)
            for n, b in shots.items():
                (out / (n + ".jpg")).write_bytes(b)
        else:
            for n, b in shots.items():
                r.log("SHOT64 %s %s" % (n, base64.b64encode(b).decode()))
        r.log("result: %s" % ("all good" if not fails else "%d problems" % len(fails)))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
