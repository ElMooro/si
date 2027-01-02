#!/usr/bin/env python3
"""ops 7687 - re-runnable: the return outlook and market movers pages on the live site, in a real browser.

Khalid, 2026-12-13: "You should also add in watch: where system would anazlyze and predict return over 1m , 6, 1 year
based on history. Also make sure all bloomberg commands have engine and charts and data behind them so when i click
them they open."

For each page (return-outlook.html, movers.html, news-tape.html): the site serves it and its document; at desktop width the charts and
tables fill, no broken values, nothing off the side, no script error; the same at a phone's width.
Read-only. Screenshots are kept in the report (SHOT blocks).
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
NAME = "ops_7687_outlook_movers_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PAGES = [
    {"path": "/return-outlook.html", "doc": "/data/return-outlook.json", "host": "ro-host", "status": "ro-status",
     "need": {"svg": 2, "rows": 8}, "marker": "JHReturnOutlook"},
    {"path": "/movers.html", "doc": "/data/finviz-signals.json", "host": "mv-host", "status": "mv-status",
     "need": {"svg": 2, "rows": 10}, "marker": "JHMovers"},
    {"path": "/news-tape.html", "doc": "/data/finviz-news.json", "host": "nt-host", "status": "nt-status",
     "need": {"svg": 3, "rows": 5}, "marker": "JHNewsTape"},
]
LOOK = """(a) => { const host = document.getElementById(a.host) || document.body;
  return { status: (document.getElementById(a.status) || {}).innerText || '',
    svg: host.querySelectorAll('svg').length, rows: host.querySelectorAll('tbody tr').length,
    tables: host.querySelectorAll('table').length,
    nan: /NaN|undefined|\\[object Object\\]/.test(host.innerHTML),
    text: host.innerText.replace(/\\s+/g, ' ').slice(0, 700),
    over: (() => { const cw = document.documentElement.clientWidth; const out = [];
      document.querySelectorAll('body *').forEach(el => { const r = el.getBoundingClientRect(); if (r.width && r.right > cw + 1) {
        const kids = [...el.children].some(c => c.getBoundingClientRect().right > cw + 1); if (!kids) out.push((el.tagName + '#' + el.id + '.' + String(el.className).slice(0, 40) + ' ' + Math.round(r.right - cw)).slice(0, 90)); } });
      return out.slice(0, 8); })(),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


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
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7687 - return outlook, market movers and news tape, live, in a real browser")
        r.section("1. the site serves both pages and their documents")
        ready = []
        for pg in PAGES:
            ok = False
            for _ in range(30):
                try:
                    html = fetch(BASE + pg["path"] + "?t=%d" % (time.time() * 1000))
                    doc = json.loads(fetch(BASE + pg["doc"] + "?t=%d" % (time.time() * 1000)))
                    if pg["marker"] in html and doc:
                        ok = True
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(15)
            if check(ok, "the site serves %s and %s" % (pg["path"], pg["doc"])):
                ready.append(pg)
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for pg in ready:
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    r.section("2. %s at %s width" % (pg["path"], label))
                    ctx = browser.new_context(viewport=vp, user_agent=UA)
                    ctx.add_init_script(held)
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                    page.goto("%s%s?nocache=%d" % (BASE, pg["path"], time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                    x = {}
                    for _ in range(60):
                        page.wait_for_timeout(700)
                        try:
                            x = page.evaluate(LOOK, {"host": pg["host"], "status": pg["status"]})
                        except Exception:  # noqa: BLE001
                            continue
                        if x.get("svg", 0) >= pg["need"]["svg"] and x.get("rows", 0) >= pg["need"]["rows"]:
                            break
                    r.log("status: %s" % (x.get("status") or "")[:300])
                    r.log("text: %s" % x.get("text"))
                    r.log("charts %s, tables %s, rows %s, over %s" % (x.get("svg"), x.get("tables"), x.get("rows"), x.get("over")))
                    check(x.get("svg", 0) >= pg["need"]["svg"], "%s %s: %s charts drawn" % (pg["path"], label, x.get("svg")))
                    check(x.get("rows", 0) >= pg["need"]["rows"], "%s %s: %s table rows" % (pg["path"], label, x.get("rows")))
                    check(not x.get("nan"), "%s %s: no broken values" % (pg["path"], label))
                    check(x.get("wide", 1) <= 0, "%s %s: nothing off the side (%s px)" % (pg["path"], label, x.get("wide")))
                    check(not errs, "%s %s: no script error%s" % (pg["path"], label, (": " + "; ".join(errs[:3])) if errs else ""))
                    shots["%s-%s" % (pg["path"].strip("/").split(".")[0], label)] = page.screenshot(type="jpeg", quality=55)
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
            r.ok("both pages work live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
