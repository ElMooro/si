#!/usr/bin/env python3
"""ops 7480 - read only, re-runnable: the every-asset smart money footprints on the live site, in a real browser.

Khalid, 2026-12-11 20:22 UTC: "You should expand it to include etfs, gold, silver, metal, crypto, etfs inflows and
outflows , leverage and every asset".

  1. the site serves the new page sections and script (waits for the Pages deploy)
  2. smart-money-footprints.html: the class tiles against the engine's assets.json; the Every asset table names
     Gold, Silver and Bitcoin with the engine's scores; a class tab (Metals) keeps only metals; a click on Gold opens
     its detail (footprints, futures positioning, its ETFs); every ETF flow board draws its rows; the leverage tiles
     show the leverage cycle and margin debt with its monthly line; the every-ETF table draws 200 rows, sorts and
     filters (Gold)
  3. ?t=GLD opens GLD with the Creations and redemptions footprint
  4. a phone's width: nothing off the side; no script error anywhere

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
NAME = "ops_7480_smart_money_assets_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
  rows = sel => [...document.querySelectorAll(sel)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  return { asof: t('fp-asof'), clsTiles: rows('#fp-assets .fp-tiles .fp-tile'), clsTabs: rows('#fp-assets .fp-tab'),
    mktRows: rows('#fp-assets > .fp-scroll > table > tbody > tr').filter(r => r.length < 600), card: (document.querySelector('#fp-assets .fp-card') || {}).innerText || '',
    cardTables: n('#fp-assets .fp-card table'), flowTiles: rows('#fp-flows .fp-tiles .fp-tile'), flowTabs: rows('#fp-flows .fp-tab'),
    flowRows: n('#fp-flows > .fp-scroll:not(.tall) > table > tbody > tr'), flow0: (rows('#fp-flows > .fp-scroll:not(.tall) > table > tbody > tr')[0] || ''), cats: n('#fp-flows .fp-scroll.tall tbody tr'),
    levTiles: rows('#fp-leverage .fp-tiles .fp-tile'), levLine: n('#fp-leverage svg polyline'), levCards: rows('#fp-leverage .fp-card h3'), levNotes: rows('#fp-leverage .fp-note'),
    etfRows: n('#fp-etfs tbody tr'), etfCount: ((document.querySelector('#fp-etfs .fp-count') || {}).innerText || ''), etf0: (rows('#fp-etfs tbody tr')[0] || ''),
    stock: ((document.querySelector('#fp-stock h2') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), stockText: (t('fp-stock') || '').slice(0, 1200), legRows: n('#fp-stock tbody tr'),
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


def sg(v):
    """the page's sign format (JavaScript toFixed(0): halves away from zero, a plus sign above zero)"""
    if v is None:
        return "\u2014"
    n = int(abs(v) + 0.5) * (1 if v >= 0 else -1)
    return ("+%d" % n) if n > 0 else str(n)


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

        r.heading("ops 7480 - every-asset smart money footprints on the live site, in a real browser (read only)")
        a = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-footprints/assets.json")["Body"].read())
        mk = {m["id"]: m for m in a["markets"]}
        r.log("assets.json: as of %s; %d markets, %d classes; ETF summary %s" % (a.get("as_of"), len(mk), len(a.get("classes") or []), json.dumps(a.get("etf_summary"))))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(40):
            try:
                html, js = fetch(BASE + "/smart-money-footprints.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/jh-smart-money-footprints.js?t=%d" % (time.time() * 1000))
                if 'id="fp-assets"' in html and 'id="fp-etfs"' in html and "futures only, not scored" in js and "assetsView" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves the page with its asset, flow, leverage and ETF sections, and the new script"):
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

            def click(page, sel):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.click(); } }", sel)
                page.wait_for_timeout(500)

            r.section("2. the page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/smart-money-footprints.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("mktRows") and x.get("flowRows") and x.get("levTiles") and x.get("etfRows"))
            r.log("date line: %s" % x.get("asof"))
            check("ETFs and" in (x.get("asof") or "") and "asset markets" in (x.get("asof") or ""), "the date line counts ETFs and asset markets: %s" % x.get("asof"))
            for t in x.get("clsTiles") or []:
                r.log("   class tile: %s" % t)
            check(len(x.get("clsTiles") or []) == len(a.get("classes") or []), "one tile per asset class: %s on the page, %s in the engine's file" % (len(x.get("clsTiles") or []), len(a.get("classes") or [])))
            check(len(x.get("mktRows") or []) == len(mk), "the Every asset table: %s rows, the engine has %s markets" % (len(x.get("mktRows") or []), len(mk)))
            for mid in ("gold", "silver", "copper", "crude", "bitcoin", "sp500", "ust_30y", "dollar"):
                m = mk.get(mid)
                row = next((q for q in x.get("mktRows") or [] if m and q.startswith(m["name"])), "")
                r.log("   %s" % row[:220])
                if mid in ("gold", "silver", "bitcoin"):
                    check(m and row and sg(m["score"]) in row, "%s reads %s on the page: %s" % (m and m["name"], m and sg(m["score"]), row[:160]))
            check(not any("object Object" in q or "NaN" in q for q in x.get("mktRows") or []), "every market row reads in words and numbers")
            snap(page, "1-every-asset", "#fp-assets")
            click(page, '[data-fp-cls="metals"]')
            y = look(page)
            metals = [m for m in mk.values() if m["cls"] == "metals"]
            check(len(y.get("mktRows") or []) == len(metals), "the Metals tab keeps the %d metal markets: %s" % (len(metals), [q.split(" ")[0] for q in y.get("mktRows") or []]))
            click(page, '[data-fp-mkt="gold"]')
            y = until(page, lambda y: y.get("card"))
            check("Gold" in y.get("card", "") and (y.get("cardTables") or 0) >= 2, "a click on Gold opens its detail: %s tables; %s" % (y.get("cardTables"), y.get("card", "")[:300].replace("\n", " ")))
            r.log("   %s" % y.get("card", "")[:1200].replace("\n", " | "))
            snap(page, "2-gold-detail", "#fp-assets .fp-card")
            click(page, '[data-fp-cls="all"]')

            for t in x.get("flowTiles") or []:
                r.log("   flow tile: %s" % t)
            seen, boards = [], (a.get("flows") or {}).get("boards") or {}
            for key in ("in_5d", "out_5d", "in_20d", "out_20d", "in_20d_pct", "out_20d_pct", "lev_in_20d", "lev_out_20d"):
                click(page, '[data-fp-flow="%s"]' % key)
                y = look(page)
                seen.append((key, y.get("flowRows"), len(boards.get(key) or []), (y.get("flow0") or "")[:60]))
            r.log("   flow boards (page rows, engine rows, first): %s" % seen)
            check(all(b == c and b > 0 for _, b, c, _ in seen), "each ETF flow board draws its rows")
            check((x.get("cats") or 0) > 10, "flows by kind of ETF: %s rows" % x.get("cats"))
            snap(page, "3-etf-flows", "#fp-flows")

            for t in x.get("levTiles") or []:
                r.log("   leverage tile: %s" % t)
            lv = a.get("leverage") or {}
            md = (lv.get("margin_debt") or {}).get("latest_b")
            tiles = " ".join(x.get("levTiles") or []).lower()
            check(md is not None and ("$%s" % "{:,.0f}".format(md)) in tiles and "leverage cycle" in tiles and "%.1f" % ((lv.get("cycle") or {}).get("score") or 0) in tiles,
                  "the leverage tiles show the cycle and margin debt $%sB" % md)
            check(x.get("levLine", 0) >= 1, "margin debt by month is drawn (%s line)" % x.get("levLine"))
            r.log("   leverage cards: %s; notes: %s" % (x.get("levCards"), x.get("levNotes")))
            check(len(x.get("levCards") or []) >= 3, "hedge funds in futures, leveraged ETFs and crypto leverage are drawn")
            snap(page, "4-leverage", "#fp-leverage")

            check(x.get("etfRows") == 200 and "ETFs" in (x.get("etfCount") or ""), "every ETF: 200 rows drawn; %s; first %s" % (x.get("etfCount"), x.get("etf0")[:140]))
            click(page, '[data-fp-esort="w20"]')
            y = look(page)
            r.log("   sorted by 20-day money: first %s" % y.get("etf0")[:160])
            page.fill("#fp-efilter", "Gold")
            page.wait_for_timeout(800)
            y = look(page)
            check(0 < (y.get("etfRows") or 0) <= 200 and "Gold" in (y.get("etf0") or ""), "the filter keeps Gold ETFs: %s; first %s" % (y.get("etfCount"), y.get("etf0")[:140]))
            snap(page, "5-every-etf", "#fp-etfs")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))

            r.section("3. ?t=GLD")
            g = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-footprints/t/GLD.json")["Body"].read())
            page.goto("%s/smart-money-footprints.html?t=GLD&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("stock"))
            check(y.get("stock", "").startswith("GLD") and "Creations and redemptions" in y.get("stockText", "") and sg(g.get("score")) in y.get("stockText", ""),
                  "?t=GLD opens GLD with the Creations and redemptions footprint: %s %s; %s legs" % (g.get("score"), g.get("verdict"), y.get("legRows")))
            r.log("   %s" % y.get("stockText")[:1200])
            snap(page, "6-gld", "#fp-stock")
            check(not errs, "no script error after ?t=GLD%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/smart-money-footprints.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("mktRows") and y.get("etfRows"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px); tables scroll inside their own box" % y.get("wide"))
            snap(page, "7-phone-assets", "#fp-assets", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), as_of=a.get("as_of"), screenshots=len(shots))
        if not fails:
            r.ok("every-asset smart money footprints work on the live site: %s/smart-money-footprints.html" % BASE)


if __name__ == "__main__":
    main()
