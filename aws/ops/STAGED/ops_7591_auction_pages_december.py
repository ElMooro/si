#!/usr/bin/env python3
"""ops 7591 - read only: after the auction catch-up (ops 7590), auctions.html and treasury-buyers.html on the live site show
auction results through December 10, with no script error."""
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7591_auction_pages_december"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
COMMON = """const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : ''; };
  const n = s => document.querySelectorAll(s).length;
  const first = s => { const e = document.querySelector(s); return e ? e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160) : ''; };
  const body = document.body.innerText;
  const base = { broken: (body.match(/\\bundefined\\b|\\bNaN\\b|\\[object Object\\]/g) || []).length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, gate: document.documentElement.classList.contains('jh-landing-on') };"""
MF = "() => { " + COMMON + """
  const charts = Object.fromEntries(['out', 'cu', 'score', 'orders', 'reg', 'metals', 'jobs', 'hours', 'world'].map(k => [k, n('#mf-chart-' + k + ' svg polyline')]));
  return Object.assign(base, { status: t('mf-status').slice(0, 400), tiles: [...document.querySelectorAll('#mf-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160)),
    out1: first('#mf-output tbody tr'), out2: first('#mf-output tbody tr:nth-child(2)'), outRows: n('#mf-output tbody tr'), cuRows: n('#mf-capacity tbody tr'),
    orders: n('#mf-orders tbody tr'), surveys: n('#mf-surveys tbody tr'), jobs: n('#mf-jobs tbody tr'), freight: n('#mf-freight tbody tr'),
    metals: n('#mf-metals-table tbody tr'), metalsText: t('mf-metals').slice(0, 500), world1: first('#mf-world tbody tr'), worldRows: n('#mf-world tbody tr'),
    forward: t('mf-forward').slice(0, 300), test: t('mf-test').slice(0, 300), sources: t('mf-sources').slice(0, 400), charts: charts,
    picks: n('#mf-pick-area option') + n('#mf-pick-area button'), spans: [...document.querySelectorAll('#mf-host [data-mc-span]')].length }); }"""
TB = "() => { " + COMMON + """
  const charts = Object.fromEntries(['hold', 'buy', 'auc', 'ic', 'gcf', 'gap'].map(k => [k, n('#tb-chart-' + k + ' svg polyline')]));
  return Object.assign(base, { status: t('tb-status').slice(0, 400), tiles: [...document.querySelectorAll('#tb-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 160)),
    week1: first('#tb-weekly tbody tr'), weeks: n('#tb-weekly tbody tr'), ops: n('#tb-ops tbody tr'), buyers1: first('#tb-buyers tbody tr'), buyers: n('#tb-buyers tbody tr'),
    recent: n('#tb-recent tbody tr'), recent1: first('#tb-recent tbody tr'), ic1: first('#tb-ic tbody tr'), ic: n('#tb-ic tbody tr'), repo: n('#tb-repo tbody tr'), repoText: t('tb-repo').slice(0, 300),
    read: t('tb-read').slice(0, 300), charts: charts }); }"""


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
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            return ok
        r.heading("ops 7591 - auction pages show December results (live site, real browser)")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def open_page(path):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                return ctx, page, errs

            ctx, page, errs = open_page("auctions.html")
            txt = ""
            for _ in range(60):
                try:
                    txt = page.evaluate("() => document.body.innerText")
                except Exception:  # noqa: BLE001
                    txt = ""
                if "newest auction" in txt:
                    break
                page.wait_for_timeout(500)
            m = re.search(r"newest auction (\S+)", txt)
            check(bool(m) and m.group(1) >= "2026-12-01", "auctions.html says: newest auction %s" % (m.group(1) if m else "not found"))
            check(bool(re.search(r"Dec 10|Dec 9|Dec 8", txt)), "auctions.html lists December auction days (%s)" % ", ".join(sorted(set(re.findall(r"\w{3}, Dec \d+", txt)))[:8]))
            check(not errs, "no script error on auctions.html %s" % errs[:2])
            ctx.close()
            ctx, page, errs = open_page("treasury-buyers.html")
            first = ""
            for _ in range(60):
                try:
                    first = page.evaluate("() => { const e = document.querySelector('#tb-recent tbody tr'); return e ? e.innerText.replace(/\\s+/g, ' ').trim().slice(0, 200) : ''; }")
                except Exception:  # noqa: BLE001
                    first = ""
                if first:
                    break
                page.wait_for_timeout(500)
            check(first.startswith("2026-12"), "treasury-buyers.html newest recent auction: %s" % first)
            check(not errs, "no script error on treasury-buyers.html %s" % errs[:2])
            ctx.close()
            browser.close()


if __name__ == "__main__":
    main()
