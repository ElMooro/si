#!/usr/bin/env python3
"""ops 9802 - justhodl-regime-board first live run, then regime-board.html in a real browser (desktop and a phone's width).

Khalid, 2026-12-17 05:34 UTC: "in current interest rates what would be best assets, best stocks best etfs to hold and how
much should you expect from them ... ranks by risk and how much to expect from that position and how long it expect you
to hold it for. It shoudl run against history before presenting it".

  1. waits for the deploy (up to 60 min), adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup in the private bucket first), runs the engine once, logs the numbers
  2. desktop: every section drawn, S&P 500 first, tabs and horizon buttons redraw, no script error, no NaN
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
NAME = "ops_9802_regime_board_first_run_and_browser_proof"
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
    gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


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
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 9802 - regime board: first live run and the page in a real browser")
        r.section("1. the engine")
        ready = False
        while time.time() - T0 < 60 * 60:
            try:
                cfg = lam.get_function(FunctionName=FN)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                    ready = True
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(30)
        if not ready:
            r.fail("not deployed within 60 minutes")
            sys.exit(1)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/regime-board-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        t = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        body = resp["Payload"].read().decode("utf-8", "replace")
        r.log("invoke %.0f s, function error: %s" % (time.time() - t, resp.get("FunctionError")))
        tail = base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")
        if resp.get("FunctionError"):
            r.fail(body[:2000])
            r.log(tail[-3000:])
            sys.exit(1)
        r.log("result: %s" % body[:1500])
        r.log("tail: %s" % tail[-1500:])

        def gj(key):
            import gzip
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            try:
                return json.loads(b)
            except Exception:  # noqa: BLE001
                return json.loads(gzip.decompress(b))

        d = gj("data/regime-board.json")
        f = gj("data/regime-board/picks.json")
        r.log("as of %s, prices to %s, coverage %s" % (d.get("as_of"), d.get("prices_to"), d.get("coverage")))
        r.log("S&P 500 history: %s" % json.dumps(d.get("sp500_history"))[:600])
        for p in d["pillars"]:
            r.log("pillar %-10s z %+.2f  %s" % (p["name"], p["z"] or 0, p.get("words")))
        for x in d["readings"]:
            r.log("reading %-14s now %s yago %s z %s pct %s" % (x["k"], x["v"], x["yago"], x["z"], x["pct"]))
        for a in d["analogs"]:
            r.log("analog %s d %s spy3 %s spy12 %s" % (a["m"], a["d"], a["spy3"], a["spy12"]))
        for g, rows in d["tables"].items():
            r.log("table %s (%d): %s" % (g, len(rows), [(x["s"], x["hold"], x["score"], (x.get("h") or {}).get(str(x["hold"]), {}).get("x") if x["hold"] else None) for x in rows[:9]]))
        for g, x in d["test"].items():
            rec = dict(x.get("record") or {})
            eras = rec.pop("eras", None)
            r.log("test %s: ic %s | record %s | eras %s | portfolio %s | most picked %s" % (g, json.dumps(x.get("ic")), json.dumps(rec), json.dumps(eras),
                                                                                            json.dumps(x.get("portfolio")), json.dumps(x.get("most_picked"))[:500]))
        r.log("desks: %s" % json.dumps(d.get("desks"))[:1500])
        r.log("notes: %s" % json.dumps(d.get("notes"))[:1500])
        r.log("splices: %s" % json.dumps((d.get("sources") or {}).get("splices"))[:1500])
        r.log("picks feed: %s rows, contract %s" % (len(f.get("rows") or []), str(f.get("contract"))[:300]))
        check(d["tables"]["assets"][0]["s"] == "SPY", "S&P 500 first in the asset table")
        check((d.get("coverage") or {}).get("stocks", 0) >= 400, "stocks covered: %s" % (d.get("coverage") or {}).get("stocks"))
        check(all(p.get("z") is not None for p in d["pillars"]), "all six pillars read")
        check(len(d.get("analogs") or []) >= 20, "%s look-alike months" % len(d.get("analogs") or []))

        r.section("2. the site serves the page")
        page_ok = False
        for _ in range(40):
            try:
                if 'id="rb-table"' in fetch(BASE + "/regime-board.html?t=%d" % (time.time() * 1000)) and "data-rb-ready" in fetch(BASE + "/jh-regime-board.js?t=%d" % (time.time() * 1000)):
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(page_ok, "the site serves regime-board.html and its script"):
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

            r.section("3. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/regime-board.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: bool(x.get("ready")))
            for k in ("status", "pillars", "read0", "an1", "anLast", "row0", "top", "tiles", "ic", "eras", "recent", "verdict", "desks", "sources"):
                r.log("%s: %s" % (k, x.get(k)))
            check(not bad_words(x.get("all")), "no NaN / undefined on the page (%s)" % bad_words(x.get("all")))
            check((x.get("readings") or 0) >= 15 and "S&P 500" in (x.get("read0") or ""), "readings table: %s rows, first %s" % (x.get("readings"), (x.get("read0") or "")[:60]))
            check((x.get("hpaths") or 0) >= 6, "history chart: %s lines" % x.get("hpaths"))
            check((x.get("analogs") or 0) >= 20, "look-alike table: %s rows" % x.get("analogs"))
            check("S&P 500" in (x.get("row0") or ""), "ranking: S&P 500 pinned first (%s)" % (x.get("row0") or "")[:80])
            check((x.get("dots") or 0) >= 10 and (x.get("curve") or 0) >= 3 and (x.get("years") or 0) >= 20, "scatter %s dots, growth curves %s, years %s" % (x.get("dots"), x.get("curve"), x.get("years")))
            snap(page, "1-now", "#s-now")
            snap(page, "2-readings", "#s-readings")
            snap(page, "3-history", "#s-history")
            click(page, "#rb-yoy")
            y = look(page)
            check(y.get("hchart") != x.get("hchart"), "change-on-a-year view redraws the history chart")
            click(page, '#rb-hbtns button[data-k="ff"]')
            snap(page, "4-history-ff-yoy", "#s-history")
            snap(page, "5-analogs", "#s-analogs")
            snap(page, "6-rank-assets", "#s-rank")
            for g in ("sectors", "industries", "etfs", "stocks"):
                click(page, '#rb-groups button[data-g="%s"]' % g)
                y = look(page)
                r.log("%s: %s rows | %s | %s" % (g, y.get("rows"), y.get("row0"), y.get("top")[:4]))
                r.log("%s test: %s | %s" % (g, y.get("tiles"), y.get("verdict")))
                check("S&P 500" in (y.get("row0") or "") and (y.get("rows") or 0) >= 5, "%s tab: %s rows, S&P 500 first" % (g, y.get("rows")))
                snap(page, "7-rank-%s" % g, "#s-rank")
                if g == "stocks":
                    snap(page, "8-test-stocks", "#s-test")
            click(page, '#rb-hz button[data-h="12"]')
            y = look(page)
            check(y.get("table") != x.get("table"), "12-month hold redraws the table")
            snap(page, "9-stocks-12m", "#s-rank")
            click(page, '#rb-groups button[data-g="assets"]')
            snap(page, "10-test-assets", "#s-test")
            snap(page, "11-desks-sources", "#s-desks")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/regime-board.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: bool(y.get("ready")))
            check(y.get("wide", 1) <= 0, "on a phone: nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "p1-top", None, quality=55)
            snap(page, "p2-rank", "#s-rank", quality=55)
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
        r.ok("the regime board works on the live site: %s/regime-board.html" % BASE)


if __name__ == "__main__":
    main()
