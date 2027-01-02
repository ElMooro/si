#!/usr/bin/env python3
"""ops 9201 - live proof of the portfolio risk engine page (risk-engine.html + jh-risk-engine.js on the shelf of
justhodl-risk-engine) in a real browser, desktop and phone width (Khalid, 2026-12-17 05:06 UTC: "I like these build
all of them", item 10: value at risk, expected loss in a crash, holdings run through 2008, 2020 and 2022).
Read only: the browser types holdings into its own page; nothing is saved anywhere but that throwaway browser.
Screenshots in the report (SHOT blocks)."""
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

NAME = "ops_9201_risk_engine_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MINE = "AAPL 50000\nNVDA $25k\nTLT 30000\nGLD 10%\nBTC 20000\nZZZQ 5000"

LOOK = """() => { const q = (s) => document.querySelector(s), t = (s) => (q(s) || {}).innerText || '';
  const rows = (s) => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160));
  return { ready: +(q('#ps-host') || { getAttribute() { return 0; } }).getAttribute('data-re-ready') || 0,
    status: t('#re-status').slice(0, 600), input: (q('#re-input') || {}).value,
    tiles: rows('#re-tiles .ps-tile'), methods: rows('#re-methods tbody tr'), bt: t('#re-bt-sum').slice(0, 400),
    core: rows('#re-core .ps-chartwrap').map(x => x.slice(0, 140)), coreSvg: document.querySelectorAll('#re-core svg path').length,
    crises: rows('#re-crises tbody tr'), cheat: rows('#re-cheat tbody tr').slice(0, 4), scen: rows('#re-scen .ps-bars .ps-bv').length,
    contrib: rows('#re-contrib tbody tr').slice(0, 6), corr: document.querySelectorAll('#re-corr td').length,
    conc: rows('#re-conc .ps-tile'), timeSvg: document.querySelectorAll('#re-time svg path').length, timeText: t('#re-time').slice(0, 200),
    years: rows('#re-years tbody tr').slice(0, 3), nYears: document.querySelectorAll('#re-years tbody tr').length,
    refs: rows('#re-refs tbody tr'), presets: rows('#re-presets button'), asof: t('#re-asof'),
    bad: (document.body.innerText.match(/NaN|undefined|\\[object/g) || []).length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}),
                                timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("1. the site serves the page, the script and the shelf")
        ok, shelf = False, None
        for _ in range(60):
            try:
                a = fetch(BASE + "/risk-engine.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-risk-engine\.js[^"]*)"', a)
                js = fetch(BASE + (m.group(1) if m else "/jh-risk-engine.js") + ("&" if m and "?" in m.group(1) else "?")
                           + "t=%d" % (time.time() * 1000))
                shelf = json.loads(fetch(BASE + "/data/risk-engine.json?t=%d" % (time.time() * 1000)))
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                if 'id="re-tiles"' in a and "JHRiskEngine" in js and "data-re-ready" in js and shelf.get("universe") \
                        and 'href: "/risk-engine.html"' in go:
                    ok = True
                    break
            except Exception as e:  # noqa: BLE001
                r.log("waiting: %s" % str(e)[:200])
            time.sleep(20)
        if not check(ok, "risk-engine.html, jh-risk-engine.js, GO RISK and data/risk-engine.json are live"):
            sys.exit(1)
        r.log("shelf as of %s, %d symbols, coverage %s" % (shelf.get("as_of"), len(shelf["universe"]),
                                                            json.dumps(shelf.get("coverage"))[:400]))

        A = load("ops_6846")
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

            def until(page, test, tries=120, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, sel, name, quality=55):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def judge(label, x, mine):
                tag = label + (" own holdings" if mine else " first view")
                check(x.get("ready", 0) >= (2 if mine else 1), "%s: the page finished (%s)" % (tag, x.get("status", "")[:300]))
                check(len(x.get("tiles") or []) >= 5, "%s: headline tiles (%s)" % (tag, x.get("tiles")))
                check(len(x.get("methods") or []) >= 7, "%s: VaR methods table (%d rows)" % (tag, len(x.get("methods") or [])))
                check("zone" in (x.get("bt") or "").lower(), "%s: back test (%s)" % (tag, (x.get("bt") or "")[:200]))
                check(len(x.get("core") or []) == 3 and (x.get("coreSvg") or 0) >= 6, "%s: 2008, 2020, 2022 replays with charts (%s)" % (tag, x.get("core")))
                check(len(x.get("crises") or []) >= 15, "%s: every stress window (%d)" % (tag, len(x.get("crises") or [])))
                check((x.get("cheat") or [""])[0].startswith("S&P 500"), "%s: S&P 500 first in the crisis heat map (%s)" % (tag, (x.get("cheat") or [""])[0][:80]))
                check((x.get("refs") or [""])[0].startswith("S&P 500"), "%s: S&P 500 first among standard portfolios (%s)" % (tag, (x.get("refs") or [""])[0][:80]))
                check((x.get("scen") or 0) >= 8, "%s: shock scenarios (%s)" % (tag, x.get("scen")))
                check(len(x.get("contrib") or []) >= 2 and (x.get("contrib") or [""])[0].startswith("S&P 500"), "%s: risk by holding, S&P 500 row first (%s)" % (tag, (x.get("contrib") or [])[:2]))
                check((x.get("timeSvg") or 0) >= 2, "%s: risk over time draws" % tag)
                check((x.get("nYears") or 0) >= 10, "%s: year table (%s years; %s)" % (tag, x.get("nYears"), (x.get("years") or [""])[0]))
                check((x.get("bad") or 0) == 0, "%s: no NaN or undefined on the page (%s)" % (tag, x.get("bad")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (tag, x.get("wide")))

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/risk-engine.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("ready", 0) >= 1)
                r.log("%s first view: %s" % (label, json.dumps(x)[:5000]))
                judge(label, x, False)
                check("example" in (x.get("status") or ""), "%s: an empty browser starts on the labelled example (%s)" % (label, (x.get("status") or "")[:160]))
                q = "desktop" if label == "desktop" else "phone"
                snap(page, "#s-now", "%s-1-headline" % q, 55 if label == "desktop" else 50)
                page.fill("#re-input", MINE)
                page.click("#re-run")
                y = until(page, lambda y: y.get("ready", 0) >= 2)
                r.log("%s own holdings: %s" % (label, json.dumps(y)[:5000]))
                judge(label, y, True)
                check("ZZZQ" in (y.get("status") or ""), "%s: an unknown symbol is named and left out (%s)" % (label, (y.get("status") or "")[:300]))
                check(any("BTCUSD" in c for c in (y.get("contrib") or [])) or "BTCUSD" in json.dumps(y), "%s: bitcoin is read" % label)
                for sec in ("#s-now", "#s-var", "#s-backtest", "#s-crisis", "#re-crises", "#s-scen", "#s-contrib", "#s-corr", "#s-conc", "#s-time", "#s-years", "#s-refs") if label == "desktop" else ("#s-now", "#s-crisis", "#s-contrib", "#s-time"):
                    snap(page, sec, "%s-2-%s" % (q, sec.strip("#")), 55 if label == "desktop" else 45)
                page.click("#re-yoy")
                page.wait_for_timeout(400)
                z = look(page)
                check("pts" in (z.get("timeText") or ""), "%s: change on a year view of risk over time (%s)" % (label, (z.get("timeText") or "")[:120]))
                if label == "desktop":
                    snap(page, "#s-time", "desktop-3-time-yoy")
                page.reload(wait_until="domcontentloaded")
                w = until(page, lambda w: w.get("ready", 0) >= 1)
                check("ZZZQ" in (w.get("input") or ""), "%s: holdings kept in this browser after reload" % label)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("risk engine page works: %s/risk-engine.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
