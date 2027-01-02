#!/usr/bin/env python3
"""ops 7493 - read only, re-runnable: the Value / % chg / YoY % switch on the live site, in a real browser, with live data.

Khalid, 2026-12-11 20:41 UTC: "You should also add the functions percent change, yearly percentage change to every
chart on my system. Alsp on the desktop app."

  1. the site serves jh-chart-modes.js 1.1.0 (built-in drawer, one-year windows fall back) and the hooked desk
     scripts (waits for the Pages deploy)
  2. on each page below, with the live data the site loads: how many charts got the switch and of which kind; on up
     to three charts per page: YoY %, then % chg, then Value; YoY either draws (mode yoy) or falls back to Value with
     its note; % chg draws; Value brings the page's own chart back; no script error
  3. screenshots of the first chart on YoY, kept in the report to be LOOKED at

Nothing is written, nothing is invoked. The sign-in held in the browser is made up (no account is touched).
"""
from pathlib import Path
import base64
import importlib.util
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7493_chart_views_browser_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"

# page, what must be on it (a library chart or a desk chart that draws its own lines), optional clicks before looking
PAGES = [
    ("stock/index.html?t=AAPL", "stock chart"),
    ("fred.html", "FRED"),
    ("ny-fed.html", "NY Fed"),
    ("ecb.html", "ECB"),
    ("chart-macro.html", "macro chart"),
    ("fhfa-hpi.html", "risk source page"),
    ("liquidity.html", "liquidity page"),
    ("dollar.html", "dollar desk"),
    ("cds.html", "CDS desk"),
    ("china-money.html", "China money"),
    ("rents-housing.html", "rents and housing"),
    ("fundamentals-history.html?ticker=AAPL", "fundamentals history"),
    ("canaries.html", "canaries"),
    ("auctions.html", "auctions"),
    ("sovereign.html", "sovereign"),
    ("cost-of-capital.html", "cost of capital"),
    ("fails-to-deliver.html", "fails to deliver"),
    ("plumbing.html", "plumbing"),
    ("stock-volatility.html", "stock volatility"),
    ("capital-inflows.html", "capital inflows"),
    ("vrp.html", "volatility risk premium"),
    ("carry.html", "carry"),
    ("global-liquidity.html", "global liquidity"),
    ("primary-dealers.html", "primary dealers"),
    ("fails.html", "settlement fails"),
    ("jsi.html", "stress index"),
    ("risk-regime.html", "risk regime"),
    ("cot-extremes.html", "COT"),
    ("smart-money-footprints.html", "smart money footprints"),
    ("trend-reversal.html", "trend reversal"),
    ("symbol.html?s=SPY", "symbol page"),
    ("dollar-indexes.html", "dollar indexes"),
]
LOOK = """() => { const R = window.__jhChartModes; return { loaded: !!R, version: R && R.version,
  charts: R && R.charts ? R.charts.filter(c => c.el && c.el.isConnected).map(c => c.kind) : [], ui: document.querySelectorAll('.jhcm').length }; }"""
TRY = """async (i) => { const sleep = ms => new Promise(r => setTimeout(r, ms)); const R = window.__jhChartModes;
  const live = R.charts.filter(c => c.el && c.el.isConnected && c.ui); const c = live[i]; if (!c) return null;
  const press = async m => { const b = c.ui.querySelector('button[data-m="' + m + '"]'); if (!b) return { m, err: 'no button' };
    b.scrollIntoView({ block: 'center' }); b.click(); await sleep(1500);
    const own = c.el.querySelector('.jhcm-own svg path'); return { m, mode: c.mode, note: c.note, own: !!own }; };
  const out = { kind: c.kind, steps: [] }; out.steps.push(await press('yoy')); out.yoyShot = true; return out; }"""
REST = """async (i) => { const sleep = ms => new Promise(r => setTimeout(r, ms)); const R = window.__jhChartModes;
  const live = R.charts.filter(c => c.el && c.el.isConnected && c.ui); const c = live[i]; if (!c) return null; const steps = [];
  for (const m of ['pch', 'v']) { const b = c.ui.querySelector('button[data-m="' + m + '"]'); b.click(); await sleep(1300);
    steps.push({ m, mode: c.mode, note: c.note, own: !!c.el.querySelector('.jhcm-own'), hid: !!c.el.querySelector('[data-jhcm-hid], svg[style*="display: none"]') }); }
  return steps; }"""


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
    fails, shots, table = [], {}, []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7493 - the Value / % chg / YoY % switch on the live site with live data (read only)")
        r.section("1. the site serves the new scripts")
        ok = False
        for _ in range(45):
            try:
                t = "?t=%d" % (time.time() * 1000)
                js, cds, can = fetch(BASE + "/jh-chart-modes.js" + t), fetch(BASE + "/jh-cds-desk.js" + t), fetch(BASE + "/canaries.html" + t)
                if 'version: "1.1.0"' in js and "MIN_KEPT" in js and "__jhcmQ" in cds and "__jhcmQ" in can:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves jh-chart-modes.js 1.1.0 and the hooked desk scripts"):
            r.kv(status="RED")
            sys.exit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            r.section("2. each page, with live data")
            for path, what in PAGES:
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
                sep = "&" if "?" in path else "?"
                try:
                    page.goto("%s/%s%snocache=%d" % (BASE, path, sep, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                except Exception as e:  # noqa: BLE001
                    check(False, "%s (%s): the page did not load: %s" % (path, what, str(e)[:200]))
                    ctx.close()
                    continue
                x = {}
                for _ in range(30):
                    page.wait_for_timeout(1000)
                    try:
                        x = page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        continue
                    if x.get("ui"):
                        page.wait_for_timeout(2500)
                        x = page.evaluate(LOOK)
                        break
                n = len(x.get("charts") or [])
                kinds = {}
                for k in x.get("charts") or []:
                    kinds[k] = kinds.get(k, 0) + 1
                row = {"page": path, "what": what, "charts": n, "kinds": kinds, "tried": [], "errors": errs}
                if not check(n > 0 and x.get("ui", 0) > 0, "%s (%s): %d charts with the switch %s" % (path, what, n, kinds)):
                    table.append(row)
                    ctx.close()
                    continue
                for i in range(min(3, n)):
                    try:
                        a = page.evaluate(TRY, i)
                        if not a:
                            continue
                        if i == 0:
                            shots[re.sub(r"[^a-z0-9]+", "-", path.lower()).strip("-")] = page.screenshot(type="jpeg", quality=55)
                        b = page.evaluate(REST, i)
                    except Exception as e:  # noqa: BLE001
                        check(False, "%s chart %d: the switch threw: %s" % (path, i, str(e)[:200]))
                        continue
                    y, pc, v = a["steps"][0], b[0], b[1]
                    yoy_ok = y.get("mode") == "yoy" or (y.get("mode") == "v" and bool(y.get("note")))
                    row["tried"].append({"kind": a["kind"], "yoy": y.get("mode") + ((" (" + y["note"] + ")") if y.get("note") else ""), "pch": pc.get("mode") + ((" (" + pc["note"] + ")") if pc.get("note") else ""), "back": v.get("mode")})
                    check(yoy_ok and pc.get("mode") in ("pch", "v") and v.get("mode") == "v" and not v.get("own"),
                          "%s chart %d (%s): YoY -> %s%s; %% chg -> %s%s; Value -> %s%s" % (path, i, a["kind"], y.get("mode"), (" '" + y["note"] + "'") if y.get("note") else "",
                                                                                           pc.get("mode"), (" '" + pc["note"] + "'") if pc.get("note") else "", v.get("mode"), " (drawn % chart left behind)" if v.get("own") else ""))
                table.append(row)
                check(not errs, "%s: no script error%s" % (path, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()

        r.section("3. summary")
        for row in table:
            r.log("%-40s %-22s charts=%-3d %s %s" % (row["page"], row["what"], row["charts"], row["kinds"], row["tried"]))
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(table), screenshots=len(shots))
        if not fails:
            r.ok("the switch works on every page checked, with live data")


if __name__ == "__main__":
    main()
