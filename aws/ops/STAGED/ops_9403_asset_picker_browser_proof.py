#!/usr/bin/env python3
"""ops 9403 - live proof of the asset picker page (asset-picker.html + jh-asset-picker.js) at desktop and phone
width in a real browser (Khalid, 2026-12-17: picking stocks and ETFs, biggest gains smallest risk in all asset
classes).  Read only.  Waits for the page and the engine's document, then checks every section and takes pictures
(SHOT blocks in the report)."""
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

NAME = "ops_9403_asset_picker_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SECTIONS = ("s-ideas", "s-stocks", "s-assets", "s-regime", "s-funds", "s-method")

LOOK = """() => { const A = window.jhAssetPicker; const d = A && A.doc;
  const rows = id => [...document.querySelectorAll('#' + id + ' tr[data-s]')];
  const first = id => (rows(id)[0] || {getAttribute: () => null}).getAttribute('data-s');
  const st = document.getElementById('ap-status');
  return { has: !!d, gen: d && d.generated_at, status: st ? st.textContent.trim().slice(0, 200) : null,
    ideas: rows('ap-ideas').length, ideasFirst: first('ap-ideas'),
    picks: rows('ap-picks').length, assets: rows('ap-assets').length, assetsFirst: first('ap-assets'),
    regime: rows('ap-regime-table').length, regimeFirst: first('ap-regime-table'),
    funds: rows('ap-funds').length, fundsFirst: first('ap-funds'),
    blendPaths: document.querySelectorAll('#ap-blend-curve path, #ap-blend-curve polyline').length,
    assetPaths: document.querySelectorAll('#ap-asset-curve path, #ap-asset-curve polyline').length,
    years: document.querySelectorAll('#ap-blend-years tr').length,
    strip: document.querySelectorAll('#ap-regime-strip i').length,
    signals: document.querySelectorAll('#ap-signals tr').length,
    vetoes: document.querySelectorAll('#ap-vetoes tr').length,
    cov: document.querySelectorAll('#ap-cov rect').length,
    warn: (document.getElementById('ap-stock-warn') || {}).textContent || '',
    regimeNow: ((document.getElementById('ap-regime-now') || {}).textContent || '').slice(0, 200),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    bg: getComputedStyle(document.body).backgroundColor,
    edge: document.querySelectorAll('.ap-edge li').length,
    provenCol: [...document.querySelectorAll('#ap-ideas th')].some(t => /Method proven/.test(t.textContent)),
    heldCol: [...document.querySelectorAll('#ap-assets th')].some(t => /Held now/.test(t.textContent)),
    assetBlank: rows('ap-assets').filter(r => (r.children[2] || {}).textContent.trim() === '—').length,
    over: [...document.querySelectorAll('body *')].filter(e => { const b = e.getBoundingClientRect(); if (!(b.right > innerWidth + 1 && b.width > 0)) return false; for (let p = e.parentElement; p; p = p.parentElement) { const o = getComputedStyle(p).overflowX; if (o === 'hidden' || o === 'auto' || o === 'scroll' || o === 'clip') return false; } return true; })
      .filter((e, i, a) => !a.some(o => o !== e && e.contains(o))).slice(0, 8)
      .map(e => e.tagName + '#' + e.id + '.' + String(e.className).slice(0, 40) + ' w' + Math.round(e.getBoundingClientRect().width) + ' r' + Math.round(e.getBoundingClientRect().right) + ' ' + (e.textContent || '').trim().slice(0, 60)),
    ideasNote: ((document.getElementById('ap-ideas-note') || {}).textContent || '').slice(0, 400) }; }"""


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

        r.section("1. the site serves the page, the GO commands and the engine's document")
        ok = False
        for _ in range(60):
            try:
                html = fetch(BASE + "/asset-picker.html?t=%d" % (time.time() * 1000))
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                doc = json.loads(fetch(BASE + "/data/asset-picker.json?t=%d" % (time.time() * 1000)))
                js = fetch(BASE + "/jh-asset-picker.js?t=%d" % (time.time() * 1000))
                if 'id="ap"' in html and 'id: "PICK"' in go and (doc.get("ideas") or []) and "ideas_rule" in js and doc.get("ideas_rule"):
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "asset-picker.html, GO PICK and data/asset-picker.json are live"):
            sys.exit(1)
        r.kv(generated_at=doc.get("generated_at"), ideas=len(doc.get("ideas") or []),
             picks=len(((doc.get("stocks") or {}).get("top")) or []))
        check(re.search(r'"PICKS"|id: "PICKS"', go) and 'id: "ETFSC"' in go, "GO PICKS and ETFSC are in the live command list")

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

            r.section("2. desktop and phone")
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/asset-picker.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = look(page)
                for _ in range(80):
                    if x.get("has") and x.get("ideas"):
                        break
                    page.wait_for_timeout(500)
                    x = look(page)
                page.wait_for_timeout(1500)
                x = look(page)
                r.log("%s: %s" % (label, json.dumps(x)[:2500]))
                check(x.get("has"), "%s: the page read the engine's document (%s)" % (label, x.get("gen")))
                check((x.get("ideas") or 0) >= 10 and x.get("ideasFirst") == "SPY", "%s: ranked ideas %s, S&P 500 first (%s)" % (label, x.get("ideas"), x.get("ideasFirst")))
                check((x.get("picks") or 0) >= 10, "%s: stock picks table %s rows" % (label, x.get("picks")))
                check((x.get("assets") or 0) >= 10 and x.get("assetsFirst") == "SPY", "%s: every asset board %s rows, S&P 500 first (%s)" % (label, x.get("assets"), x.get("assetsFirst")))
                check((x.get("funds") or 0) >= 10 and x.get("fundsFirst") == "SPY", "%s: ETF scorecard %s rows, S&P 500 first (%s)" % (label, x.get("funds"), x.get("fundsFirst")))
                check((x.get("regime") or 0) >= 5 and x.get("regimeFirst") == "SPY", "%s: regime table %s rows, S&P 500 first" % (label, x.get("regime")))
                check((x.get("blendPaths") or 0) >= 2 and (x.get("assetPaths") or 0) >= 1, "%s: record curves draw (%s / %s)" % (label, x.get("blendPaths"), x.get("assetPaths")))
                check((x.get("years") or 0) >= 25, "%s: year by year record back to the 1990s (%s rows)" % (label, x.get("years")))
                check((x.get("strip") or 0) >= 300, "%s: regime strip since 1996 (%s months)" % (label, x.get("strip")))
                check((x.get("signals") or 0) >= 8 and (x.get("vetoes") or 0) >= 3, "%s: signal and accounting screen records (%s / %s)" % (label, x.get("signals"), x.get("vetoes")))
                check((x.get("edge") or 0) >= 3 and x.get("provenCol") and x.get("heldCol"), "%s: proven / not proven read (%s lines), Method proven and Held now columns" % (label, x.get("edge")))
                check((x.get("assetBlank") or 0) * 2 <= (x.get("assets") or 0), "%s: asset estimates filled (%s of %s blank)" % (label, x.get("assetBlank"), x.get("assets")))
                check("earlier months like today" in (x.get("ideasNote") or ""), "%s: ideas note names the thin-history rule" % label)
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px%s)" % (label, x.get("wide"), "; " + " | ".join(x.get("over") or []) if x.get("wide") else ""))
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                for sec in SECTIONS:
                    page.evaluate("id => { const e = document.getElementById(id); if (e) e.scrollIntoView({ block: 'start' }); }", sec)
                    page.wait_for_timeout(600)
                    shots["%s-%s" % (label, sec)] = page.screenshot(type="jpeg", quality=55 if label == "desktop" else 50)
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
            r.ok("asset picker live: %s/asset-picker.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
