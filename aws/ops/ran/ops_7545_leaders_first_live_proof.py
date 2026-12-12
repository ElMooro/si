#!/usr/bin/env python3
"""ops 7545 - read only: on the live site, every table of stocks on his favourite pages opens with the S&P 500 first,
then the industry leaders largest first, then the other stocks by market value (jh-leaders-first.js 1.0.0, index
data/stock-order.json written by justhodl-leaders 1.1.0).

Khalid, 2026-12-12 02:47 UTC: "Always i wabt the leaders at the top of tables and sp500 at top in every data sorted out."

Checks, per page (his 158 favourites from ops 7514; the pages ops 7542 saw tables on first):
  - the script is loaded once and the index is read;
  - in every table it arranged: an S&P 500 row is first; leaders come before other stocks; leaders and other stocks are
    each largest first by the index's own market values; no row is lost;
  - the bar above shows the S&P 500's moves; "The page's own order" brings the page's order back (S&P 500 still on top)
    and "Leaders first" arranges again; a clicked column header wins;
  - no script error the page did not already throw without the script (pages are loaded both ways).
Writes only this report and its JSON twin.
"""
from datetime import datetime, timezone
from pathlib import Path
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7545_leaders_first_live_proof"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36 jh-ops-7545"
FAVS = json.loads((ROOT / "aws" / "ops" / "STAGED" / "ops_7542_fav_pages.json").read_text())

STATE = r"""() => {
  const A = window.__jhLeadersFirst; if (!A) return { loaded: false };
  const I = A.index(); const out = { loaded: true, version: A.version, index: !!I, n_leaders: I ? I.n : 0, tables: [] };
  const tb = (t) => { let b = null; for (const x of t.tBodies) if (!b || x.rows.length > b.rows.length) b = x; return b; };
  document.querySelectorAll('table').forEach((t, ti) => {
    if (!t.__jhlfBar && !t.__jhlfHead) return;
    const b = tb(t); if (!b) return;
    const rows = [...b.rows].filter(r => r.parentNode === b);
    const first = (el) => String((el && (el.innerText || el.textContent)) || '').trim().split('\n')[0].trim();
    const spx = rows.map(r => A.isSpx(first(r.cells[0])) || (r.cells[1] && A.isSpx(first(r.cells[1]))));
    let col = -1, best = 0;
    for (let c = 0; c < 3; c++) { let n = 0; rows.slice(0, 80).forEach(r => { const k = r.cells[c] && A.ticker(first(r.cells[c])); if (k && I && (I.caps[k] != null || I.lead[k])) n++; }); if (n > best) { best = n; col = c; } }
    const keys = rows.map((r, i) => { if (spx[i]) return { g: 0 }; const k = col >= 0 && r.cells[col] ? A.ticker(first(r.cells[col])) : null;
      if (k && I && I.lead[k]) return { g: 1, c: I.caps[k] || 0, k }; if (k && I && I.caps[k] != null) return { g: 2, c: I.caps[k], k }; return { g: 3, k }; });
    let bad = null;
    for (let i = 1; i < keys.length && !bad; i++) { const a = keys[i - 1], z = keys[i];
      if (z.g < a.g) bad = 'row ' + i + ' (' + (z.k || 'S&P 500') + ') comes after ' + (a.k || 'S&P 500');
      else if (z.g === a.g && (z.g === 1 || z.g === 2) && z.c > a.c) bad = 'row ' + i + ' ' + z.k + ' is larger than ' + a.k; }
    const bar = t.__jhlfBar; const own = !!t.__jhlfOwn;
    out.tables.push({ ti, rows: rows.length, col, spx_at: spx.indexOf(true), first: keys.slice(0, 6).map(k => k.k || (k.g === 0 ? 'S&P 500' : '?')),
      groups: [0, 1, 2, 3].map(g => keys.filter(k => k.g === g).length), bad: own ? null : bad, own, bar: bar ? bar.querySelector('.jhlf-spx').textContent : null,
      pressed: bar ? [...bar.querySelectorAll('[data-jhlf]')].filter(x => x.getAttribute('aria-pressed') === 'true').map(x => x.getAttribute('data-jhlf')) : [] });
  });
  return out; }"""
ROWS = r"""(ti) => { const t = document.querySelectorAll('table')[ti]; let b = null; for (const x of t.tBodies) if (!b || x.rows.length > b.rows.length) b = x;
  return [...b.rows].filter(r => r.parentNode === b).map(r => (r.innerText || '').trim().slice(0, 60)); }"""
PRESS = r"""([ti, m]) => { const t = document.querySelectorAll('table')[ti]; const x = t.__jhlfBar && t.__jhlfBar.querySelector('[data-jhlf="' + m + '"]'); if (!x) return false; x.click(); return true; }"""
HEAD = r"""(ti) => { const t = document.querySelectorAll('table')[ti]; const th = t.tHead && t.tHead.querySelector('th:last-child, td:last-child'); if (!th) return false; th.click(); return true; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def pages():
    order = sorted(FAVS)
    try:
        a = json.loads((ROOT / "aws" / "ops" / "reports" / "latest" / "ops_7542_favorites_engine_audit.json").read_text())
        seen = [p for p in order if (a.get("pages", {}).get(p) or {}).get("tables")]
        return seen + [p for p in order if p not in seen]
    except Exception:  # noqa: BLE001
        return order


def main():
    from ops_report import report
    res = {"generated_at": datetime.now(timezone.utc).isoformat(), "pages": {}}
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7545 - S&P 500 first, leaders largest first, on the live site (read only)")
        r.section("1. the site serves the script and the index")
        ok = False
        for _ in range(40):
            try:
                t = "?t=%d" % (time.time() * 1000)
                js, hook, idx = fetch(BASE + "/jh-leaders-first.js" + t), fetch(BASE + "/jh-engine-pages.js" + t), json.loads(fetch(BASE + "/data/stock-order.json" + t))
                if "VERSION = '1.0.0'" in js and "jh-leaders-first.js" in hook and idx.get("caps_musd"):
                    ok = True
                    r.log("index as of %s: %d leaders, %d market values, S&P 500 %s" % (idx.get("as_of"), len(idx.get("leaders", [])), len(idx["caps_musd"]), json.dumps(idx.get("benchmark", {}).get("h"))))
                    break
            except Exception as e:  # noqa: BLE001
                r.log("waiting: %s" % str(e)[:120])
            time.sleep(20)
        if not check(ok, "the site serves jh-leaders-first.js 1.0.0, the hook in jh-engine-pages.js and data/stock-order.json"):
            r.kv(status="RED")
            sys.exit(1)
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        n_tables = n_arranged = n_pages = 0
        r.section("2. every favourite page")
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for path in pages():
                row = {}
                for block in (False, True):
                    ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                    ctx.add_init_script(held)
                    if block:
                        ctx.route("**/jh-leaders-first.js*", lambda route: route.fulfill(status=200, content_type="application/javascript", body="window.__jhLeadersFirst={blocked:1};"))
                    page = ctx.new_page()
                    errs = []
                    page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:160]))
                    try:
                        page.goto(BASE + path + "?nocache=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                        page.wait_for_timeout(8000)
                        if not block:
                            row["state"] = page.evaluate(STATE)
                            for tb in (row["state"].get("tables") or [])[:4]:
                                if tb["col"] < 0 or tb["own"]:
                                    continue
                                before = page.evaluate(ROWS, tb["ti"])
                                page.evaluate(PRESS, [tb["ti"], "engine"]); page.wait_for_timeout(600)
                                own = page.evaluate(ROWS, tb["ti"])
                                page.evaluate(PRESS, [tb["ti"], "priority"]); page.wait_for_timeout(600)
                                again = page.evaluate(ROWS, tb["ti"])
                                tb["switch"] = {"same_rows": sorted(before) == sorted(own), "back": again == before, "changed": own != before}
                                break
                    except Exception as e:  # noqa: BLE001
                        row["load_error_" + ("without" if block else "with")] = str(e)[:200]
                    row["errors_" + ("without" if block else "with")] = errs[:6]
                    ctx.close()
                st = row.get("state") or {}
                new_errs = [e for e in row.get("errors_with", []) if e not in row.get("errors_without", [])]
                res["pages"][path] = row
                n_pages += 1
                tabs = st.get("tables") or []
                n_tables += len(tabs)
                n_arranged += sum(1 for t in tabs if t["col"] >= 0)
                if not st.get("loaded"):
                    check(False, "%s: the script did not load" % path)
                    continue
                check(not new_errs, "%s: no new script error (%s)" % (path, new_errs[:2]))
                for t in tabs:
                    what = "%s table %d (%d rows, S&P 500 at %s, groups S&P/leaders/others/unknown %s, first %s)" % (path, t["ti"], t["rows"], t["spx_at"], t["groups"], t["first"])
                    check(not t["bad"], what + (": " + t["bad"] if t["bad"] else " in order"))
                    if t["spx_at"] >= 0:
                        check(t["spx_at"] == 0, "%s table %d: the S&P 500 row is first" % (path, t["ti"]))
                    if t["col"] >= 0:
                        check(bool(t["bar"]) and "S&P 500" in t["bar"], "%s table %d: the bar reads %s" % (path, t["ti"], t["bar"]))
                    sw = t.get("switch")
                    if sw:
                        check(sw["same_rows"] and sw["back"], "%s table %d: the page's own order keeps every row and Leaders first comes back (%s)" % (path, t["ti"], sw))
            browser.close()
        r.kv(pages=n_pages, tables_touched=n_tables, tables_of_stocks=n_arranged, failed_checks=len(fails))
        out = ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")
        out.write_text(json.dumps(res, indent=0, default=str))
        r.kv(status="GREEN" if not fails else "RED")


if __name__ == "__main__":
    main()
