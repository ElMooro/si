#!/usr/bin/env python3
"""ops 8062 - read only, re-runnable: the ETF holdings desk on the live site, in a real browser.

Khalid, 2026-12-15: "Add ETF holdings"

  0. the engine's headline in the bucket
  1. the site serves etf-holdings-desk.html and its script
  2. the page: status, boards, SPY's every line (largest first), sector mix against the S&P 500, overlap, what it added
     and cut; ARKK by its link; NVDA's funds with the S&P 500 funds first; every fund with the S&P 500 funds first;
     nothing off the side; no script error
  3. a phone's width

Screenshots are kept in the report (SHOT blocks). Nothing is written, nothing is invoked.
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
NAME = "ops_8062_etf_holdings_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const col = (s, i) => [...document.querySelectorAll(s + ' tbody tr')].map(r => ((r.children[i] || {}).innerText || '').trim());
  return { status: t('eh-status'), fundTitle: t('eh-fund-title'), stockTitle: t('eh-stock-title'), tiles: [...document.querySelectorAll('#eh-fund-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    bought: n('#eh-bought tbody tr'), sold: n('#eh-sold tbody tr'), news: n('#eh-new tbody tr'), afunds: n('#eh-afunds tbody tr'),
    holdRows: n('#eh-holdings tbody tr'), holdCount: t('eh-hold-count'), holdW: col('#eh-holdings', 3).slice(0, 12).map(parseFloat), holdT: col('#eh-holdings', 0).slice(0, 10),
    mix: n('#eh-mix svg rect'), weights: n('#eh-weights svg polyline'), changes: n('#eh-changes tbody tr'), changesNote: (t('eh-changes') || '').slice(0, 300),
    overlap: col('#eh-overlap', 0).slice(0, 6), stockFunds: col('#eh-stock', 0).slice(0, 8), stockRows: n('#eh-stock tbody tr'),
    funds: col('#eh-funds', 0).slice(0, 8), fundsCount: t('eh-funds-count'), notes: (t('eh-notes') || '').slice(0, 400),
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

        r.heading("ops 8062 - the ETF holdings desk on the live site, in a real browser (read only)")
        r.section("0. the engine's headline")
        raw = s3.get_object(Bucket=BUCKET, Key="data/etf-holdings.json")["Body"].read()
        head = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        r.log("version %s, built %s: %s funds, %s stocks, %s lines; %s with changes, %s with a month; boards %s; sources %s" % (
            head.get("version"), str(head.get("generated_at"))[:19], head.get("funds"), head.get("stocks"), head.get("lines"), head.get("with_changes"),
            head.get("with_month"), head.get("boards_window"), json.dumps(head.get("sources"))[:300]))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/etf-holdings-desk.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-etf-holdings-desk\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-etf-holdings-desk.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="eh-host"' in html and "JHEtfHoldingsDesk" in js and "boards_window" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves etf-holdings-desk.html and its script"):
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

            def until(page, test, tries=60, step=500):
                x = look(page)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page)
                return x

            def snap(page, name, sel=None, quality=55):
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
            page.goto("%s/etf-holdings-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("holdRows") and x.get("stockRows") and x.get("funds"))
            r.log("status: %s" % (x.get("status") or "")[:600])
            r.log("fund: %s | tiles: %s" % (x.get("fundTitle"), x.get("tiles")))
            check("funds" in (x.get("status") or "") and "holdings lines" in (x.get("status") or ""), "the status line reads the headline")
            check((x.get("fundTitle") or "").startswith("SPY"), "the page opens on SPY: %s" % x.get("fundTitle"))
            w = [v for v in x.get("holdW") or [] if v == v]
            check(len(w) >= 10 and w == sorted(w, reverse=True), "SPY's lines largest first: %s %s" % (x.get("holdT"), w[:6]))
            check((x.get("holdRows") or 0) >= 100, "SPY holdings table: %s rows shown (%s)" % (x.get("holdRows"), x.get("holdCount")))
            check((x.get("mix") or 0) >= 8, "sector mix drawn against the S&P 500: %s bars" % x.get("mix"))
            r.log("bought board %s rows, sold %s, new positions %s, busiest active funds %s" % (x.get("bought"), x.get("sold"), x.get("news"), x.get("afunds")))
            check((x.get("bought") or 0) > 0 and (x.get("sold") or 0) > 0, "the buy and sell boards have rows")
            r.log("SPY changes: %s rows; %s" % (x.get("changes"), x.get("changesNote")))
            sf = x.get("stockFunds") or []
            check(sf[:1] and sf[0].startswith("SPY") or (sf[:1] and sf[0][:3] in ("IVV", "VOO")), "NVDA's holders, the S&P 500 funds first: %s (%s rows)" % (sf, x.get("stockRows")))
            fd = x.get("funds") or []
            check(fd[:1] and fd[0].startswith("SPY"), "every fund, the S&P 500 funds first: %s (%s)" % (fd, x.get("fundsCount")))
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "1-top")
            snap(page, "2-fund", "#s-fund")
            snap(page, "3-holdings", "#eh-holdings")
            page.evaluate("() => { location.hash = 'f=ARKK'; }")
            y = until(page, lambda y: (y.get("fundTitle") or "").startswith("ARKK") and y.get("holdRows"))
            r.log("ARKK: %s | tiles %s | changes %s rows: %s | overlap %s" % (y.get("fundTitle"), y.get("tiles"), y.get("changes"), y.get("changesNote"), y.get("overlap")))
            check((y.get("fundTitle") or "").startswith("ARKK") and (y.get("holdRows") or 0) >= 20, "ARKK opens by its link: %s rows" % y.get("holdRows"))
            check((y.get("overlap") or [""])[0].startswith("SPY"), "ARKK's overlap list starts with the S&P 500: %s" % y.get("overlap"))
            snap(page, "4-arkk", "#s-fund")
            page.evaluate("() => { location.hash = 's=AAPL'; }")
            z = until(page, lambda z: (z.get("stockTitle") or "").startswith("AAPL") and z.get("stockRows"))
            check((z.get("stockTitle") or "").startswith("AAPL") and (z.get("stockRows") or 0) >= 50, "AAPL's funds by link: %s rows, first %s" % (z.get("stockRows"), z.get("stockFunds")))
            snap(page, "5-stock", "#s-stock")
            snap(page, "6-boards", "#s-boards")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/etf-holdings-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("holdRows"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "7-phone", quality=50)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), funds=head.get("funds"), screenshots=len(shots))
        if not fails:
            r.ok("the ETF holdings desk works on the live site: %s/etf-holdings-desk.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
