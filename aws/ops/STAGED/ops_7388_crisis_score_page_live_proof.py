#!/usr/bin/env python3
"""ops 7388 (title check case-blind: the page shows titles in capitals) - re-runnable, read-only: the crisis score page on the live site, in a real browser.

Khalid, 2026-12-13: "The areas that are starting to show sogns of stress should show under watch in red flashing
under stress and stress should also be in red flashing"

  1. the site serves crisis-score.html and jh-crisis-score.js
  2. crisis-score.html: the header (score, band, flashing when at WATCH or above), the six areas most stressed first,
     every area at WATCH or above flashing red (animation running, quicker at each band), the calm ones not; the
     chart in each view and span, an area's own chart on a click, the record, every reading tested, method; nothing
     off the side; no script error
  3. a phone's width

Nothing is written. Screenshots are kept in the report (SHOT blocks).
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
NAME = "ops_7388_crisis_score_page_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
DOC = "https://justhodl-dashboard-live.s3.amazonaws.com/data/crisis-score.json"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const areas = [...document.querySelectorAll('#cr-areas .cr-area')].map(a => { const cs = getComputedStyle(a);
    return { reading: a.getAttribute('data-cr-area'), cls: a.className, anim: cs.animationName, dur: cs.animationDuration, txt: a.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160) }; });
  const head = document.querySelector('.cr-head'); const hcs = head ? getComputedStyle(head) : null;
  return { status: (t('cr-status') || '').slice(0, 500), headCls: head ? head.className : null, headAnim: hcs ? hcs.animationName : null,
    areas: areas, chart: n('#cr-chart svg polyline') + n('#cr-chart svg rect'), bars: n('#cr-chart svg rect'), ctitle: t('cr-ctitle'),
    record: n('#cr-record tbody tr'), engines: n('#cr-engines tbody tr'), method: (t('cr-sources') || '').slice(0, 300),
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


def band(x, bands):
    out = bands[0]["band"]
    for b in sorted(bands, key=lambda z: z["from"]):
        if x >= b["from"]:
            out = b["band"]
    return out


def main():
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7388 - crisis score page on the live site: stressed areas flash red")
        D = json.loads(fetch(DOC + "?t=%d" % (time.time() * 1000)))
        want = {p["reading"]: band(p["pct"], D["bands"]) for p in D["parts"]}
        r.log("score %s %s; areas %s" % (D.get("score"), D.get("band"), json.dumps(want)))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/crisis-score.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-crisis-score\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-crisis-score.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="cr-host"' in html and "@keyframes cr-pulse" in html and "JHCrisisScore" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves crisis-score.html and its script"):
            raise SystemExit(1)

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

            def until(page, test, tries=60, step=500):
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
                    page.wait_for_timeout(500)
                try:
                    shots[name] = page.screenshot(type="jpeg", quality=quality)
                except Exception as e:  # noqa: BLE001
                    r.log("screenshot %s not taken: %s" % (name, str(e)[:120]))

            r.section("2. the page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/crisis-score.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: len(x.get("areas") or []) == 6 and x.get("chart") and x.get("record") and x.get("engines"))
            r.log("status: %s" % x.get("status"))
            hot = D["score"] >= 60
            check(("cr-flash" in (x.get("headCls") or "")) == hot and (x.get("headAnim") == "cr-pulse") == hot,
                  "the header %s (class %s, animation %s)" % ("flashes red" if hot else "is calm", x.get("headCls"), x.get("headAnim")))
            areas = x.get("areas") or []
            for a in areas:
                r.log("   area %s | %s | %s %s | %s" % (a["reading"], a["cls"], a["anim"], a["dur"], a["txt"]))
            check([a["reading"] for a in areas] == [p["reading"] for p in sorted(D["parts"], key=lambda p: -p["pct"])], "six areas, most stressed first")
            dur = {"WATCH": "1.6s", "ELEVATED": "1.1s", "STRESSED": "0.7s", "CRISIS": "0.4s"}
            bad = []
            for a in areas:
                b = want.get(a["reading"])
                if b in dur:
                    if not ("cr-flash" in a["cls"] and a["anim"] == "cr-pulse" and a["dur"] == dur[b] and b in a["txt"]):
                        bad.append((a["reading"], b, a["anim"], a["dur"]))
                elif "cr-flash" in a["cls"] or a["anim"] not in ("none", ""):
                    bad.append((a["reading"], b, a["anim"], a["dur"]))
            n_hot = sum(1 for b in want.values() if b in dur)
            check(not bad, "%d areas at WATCH or above flash red at their band's pace, %d calm ones do not%s" % (n_hot, 6 - n_hot, (": " + str(bad)) if bad else ""))
            check((x.get("record") or 0) >= 8 and (x.get("engines") or 0) >= 20, "the record: %s episodes; %s readings tested" % (x.get("record"), x.get("engines")))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "1-top")
            page.wait_for_timeout(350)
            snap(page, "1b-top-half-beat")
            snap(page, "2-chart", "#s-history")
            views = []
            for sel in ('[data-cr-mode="year"]', '[data-cr-span="2016-12-01"]', '[data-cr-span="2025-12-01"]', '[data-cr-mode="level"]', '[data-cr-span="2001-01-01"]'):
                page.click(sel)
                page.wait_for_timeout(400)
                y = look(page)
                views.append((sel, y.get("chart"), y.get("bars")))
                if sel == '[data-cr-span="2016-12-01"]':
                    snap(page, "3-year-change", "#s-history")
            check(all(v for _, v, _ in views), "each view and span draws: %s" % views)
            first = areas[0]["reading"] if areas else ""
            page.click('#cr-areas [data-cr-area="%s"]' % first)
            page.wait_for_timeout(900)
            y = look(page)
            check(y.get("chart") and "percentile" in (y.get("ctitle") or "").lower(), "a click on an area draws it: %s" % y.get("ctitle"))
            snap(page, "4-area-chart", "#s-history")
            snap(page, "5-record", "#s-record")
            snap(page, "6-engines", "#s-engines")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, is_mobile=True)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/crisis-score.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: len(x.get("areas") or []) == 6 and x.get("chart"))
            check(x.get("wide", 1) <= 0, "nothing off the side on a phone (%s px)" % x.get("wide"))
            snap(page, "7-phone", quality=55)
            snap(page, "8-phone-areas", "#s-areas", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), score=D.get("score"), screenshots=len(shots))
        if not fails:
            r.ok("the crisis score page works on the live site: %s/crisis-score.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
