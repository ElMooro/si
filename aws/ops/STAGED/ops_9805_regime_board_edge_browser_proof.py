#!/usr/bin/env python3
"""ops 9805 - regime board 1.1.3 in a real browser: the per-group edge banner, both ranking rules side by side, the blend's weights.

Khalid, 2026-12-17 05:34 UTC: "in current interest rates what would be best assets, best stocks best etfs to hold and how
much should you expect from them ... ranks by risk and how much to expect from that position and how long it expect you
to hold it for. It shoudl run against history before presenting it".

  1. reads the live documents (data/regime-board.json, picks.json): version 1.1.3, method 1.1, an edge for every group
  2. waits for the site to serve page 1.1.3, then desktop: every tab has S&P 500 first, its edge banner, and the
     comparison and weights panels; no script error, no NaN
  3. a phone's width: nothing off the side

Screenshots go in the report (SHOT blocks). The sign-in held in the browser is made up (no account is touched).
"""
from datetime import datetime, timezone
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
NAME = "ops_9805_regime_board_edge_browser_proof"
BUCKET = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
FN = "justhodl-regime-board"
SCHED = "justhodl-regime-board-daily"
PUSHED = datetime(2026, 12, 17, 5, 52, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = s => document.querySelectorAll(s).length,
  rows = s => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  return { ready: document.documentElement.getAttribute('data-rb-ready'), status: t('rb-status'), pillars: (t('rb-pillars') || '').slice(0, 900),
    readings: n('#rb-readings tbody tr'), read0: rows('#rb-readings tbody tr')[0] || '', hpaths: n('#rb-hchart path'), hchart: (document.getElementById('rb-hchart') || {innerHTML: ''}).innerHTML.length,
    analogs: n('#rb-analogs tbody tr'), an1: rows('#rb-analogs tbody tr').slice(0, 4), anLast: rows('#rb-analogs tbody tr').slice(-1)[0] || '',
    rows: n('#rb-table tbody tr'), row0: rows('#rb-table tbody tr')[0] || '', top: rows('#rb-table tbody tr').slice(1, 8), table: (document.getElementById('rb-table') || {innerHTML: ''}).innerHTML.length,
    dots: n('#rb-scatter circle'), tiles: (t('rb-test-tiles') || '').slice(0, 900), curve: n('#rb-curve path'), years: n('#rb-years tbody tr'),
    ic: (t('rb-ic') || '').slice(0, 500), eras: (t('rb-eras') || '').slice(0, 500), recent: (t('rb-recent') || '').slice(0, 500), verdict: t('rb-verdict'),
    desks: (t('rb-desks') || '').slice(0, 800), sources: (t('rb-sources') || '').slice(0, 1500), tabs: n('#rb-groups button'),
    all: document.body.innerText, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    gate: document.documentElement.classList.contains('jh-landing-on'), edge: t('rb-edge'), edgeCls: (document.getElementById('rb-edge') || {}).className,
    compare: n('#rb-compare tr'), compareT: (t('rb-compare') || '').slice(0, 900), weights: (t('rb-weights') || '').slice(0, 900) }; }"""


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
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 9805 - regime board 1.1.3 in a real browser")
        r.section("1. the live documents")

        def gj(key):
            import gzip
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            try:
                return json.loads(b)
            except Exception:  # noqa: BLE001
                return json.loads(gzip.decompress(b))

        d = gj("data/regime-board.json")
        f = gj("data/regime-board/picks.json")
        r.log("engine %s, generated %s, as of %s, coverage %s, method %s" % (d.get("version"), d.get("generated_at"), d.get("as_of"), d.get("coverage"), d.get("method_used")))
        if not check(d.get("version") == "1.1.3" and d.get("method_used") == "1.1", "engine 1.1.3 with the blend in use"):
            sys.exit(1)
        cashy = {"SGOV", "BIL", "BILS", "USFR", "TFLO", "JPST", "MINT", "SHV", "ICSH", "GBIL", "FLOT", "NEAR", "PULS"}
        etf_top = [x["s"] for x in d["tables"].get("etfs", []) if not (x.get("bench") or x["s"] == "SPY")][:5]
        check(len([s_ for s_ in etf_top if s_ in cashy]) <= 1, "ETF top 5 is not cash-like funds: %s" % etf_top)
        ind = [x for x in d["tables"].get("industries", []) if not (x.get("bench") or x["s"] == "SPY")]
        check(ind and sum(1 for x in ind if x.get("hold")) >= len(ind) // 2,
              "industries read (as of %s): %d of %d with a hold" % ((d.get("tables_as_of") or {}).get("industries"), sum(1 for x in ind if x.get("hold")), len(ind)))
        edge = d.get("edge") or {}
        for g in ("assets", "sectors", "industries", "etfs", "stocks"):
            check(g in edge, "edge for %s: %s" % (g, json.dumps(edge.get(g))))
        lv = {}
        for row in f.get("rows") or []:
            lv.setdefault(row.get("g"), set()).add(row.get("edge"))
        check(all(len(v) == 1 and None not in v for v in lv.values()) and lv, "picks feed: one edge per group %s" % {g: sorted(map(str, v)) for g, v in lv.items()})
        for g, rows in d["tables"].items():
            r.log("table %s: %s" % (g, [(x["s"], x["hold"], x["score"], ((x.get("h") or {}).get(str(x["hold"])) or {}).get("x") if x["hold"] else None) for x in rows[:9]]))

        r.section("2. desktop")
        page_ok = False
        for _ in range(80):
            try:
                if "rb-edge" in fetch(BASE + "/regime-board.html?t=%d" % (time.time() * 1000)) and "VERSION = '1.1.3'" in fetch(BASE + "/jh-regime-board.js?t=%d" % (time.time() * 1000)):
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(page_ok, "the site serves page 1.1.3"):
            sys.exit(1)
        A = load("ops_6846")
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

            def until(page, test, tries=80, step=500):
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
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.dispatchEvent(new MouseEvent('click', {bubbles: true})); } }", sel)
                page.wait_for_timeout(700)

            def bad_words(text):
                return [w for w in ("NaN", "undefined", "object Object", "Infinity") if w in (text or "")]

            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/regime-board.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: bool(x.get("ready")))
            r.log("status: %s" % x.get("status"))
            check(not bad_words(x.get("all")), "no NaN / undefined on the page (%s)" % bad_words(x.get("all")))
            snap(page, "1-top")
            for g in ("assets", "sectors", "industries", "etfs", "stocks"):
                click(page, '#rb-groups button[data-g="%s"]' % g)
                y = look(page)
                e = edge.get(g) or {}
                r.log("%s: %s rows | %s | %s" % (g, y.get("rows"), y.get("row0"), (y.get("top") or [])[:5]))
                r.log("%s banner [%s]: %s" % (g, y.get("edgeCls"), y.get("edge")))
                r.log("%s compare: %s" % (g, y.get("compareT")))
                r.log("%s weights: %s" % (g, y.get("weights")))
                check("S&P 500" in (y.get("row0") or "") and (y.get("rows") or 0) >= 5, "%s tab: %s rows, S&P 500 first" % (g, y.get("rows")))
                check(("e-" + str(e.get("level"))) in (y.get("edgeCls") or "") and len(y.get("edge") or "") > 40, "%s tab: edge banner '%s'" % (g, (y.get("edge") or "")[:120]))
                check((y.get("compare") or 0) >= 3 and len(y.get("weights") or "") > 40, "%s tab: comparison (%s rows) and weights drawn" % (g, y.get("compare")))
                snap(page, "2-rank-%s" % g, "#s-rank")
                snap(page, "3-test-%s" % g, "#rb-compare")
            check(look(page).get("wide", 1) <= 0, "nothing off the side")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/regime-board.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: bool(y.get("ready")))
            check(y.get("wide", 1) <= 0, "on a phone: nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "p1-rank", "#s-rank", quality=55)
            snap(page, "p2-compare", "#rb-compare", quality=55)
            check(not errs3, "on a phone: no script error%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if fails:
            sys.exit(1)
        r.ok("regime board 1.1.3 works on the live site: %s/regime-board.html" % BASE)


if __name__ == "__main__":
    main()
