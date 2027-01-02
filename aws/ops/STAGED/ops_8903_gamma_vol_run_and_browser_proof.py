#!/usr/bin/env python3
"""ops 8903 - justhodl-gamma-vol first live run, then both pages in a real browser (desktop and a phone's width).

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (items 4 + 7: dealer gamma, vanna and charm with the flip
and walls; the volatility surface, skew, term structure, implied vs realised vol, the premium and the VIX curve).

  1. waits for the deploy (up to 45 min), adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup in the private bucket first), runs the engine once unless a run already wrote the documents, logs the numbers
  2. desktop: both pages drawn, S&P 500 / VIX first, buttons redraw, estimates labelled, no script error
  3. a phone's width: nothing off the side, no script error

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
NAME = "ops_8903_gamma_vol_run_and_browser_proof"
BUCKET = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
FN = "justhodl-gamma-vol"
SCHED = "justhodl-gamma-vol-daily"
PUSHED = datetime(2026, 12, 17, 5, 26, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK_DG = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = s => document.querySelectorAll(s).length,
  rows = s => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  const h = document.getElementById('dg-host'), r0 = document.querySelector('#dg-board tbody tr');
  return { ready: h && h.getAttribute('data-dg-ready'), status: t('dg-status'), lead: (t('dg-lead') || '').slice(0, 1500),
    rows: n('#dg-board tbody tr'), first: r0 && r0.getAttribute('data-k'), row0: rows('#dg-board tbody tr')[0] || '', row1: rows('#dg-board tbody tr')[1] || '',
    tiles: (t('dg-tiles') || '').slice(0, 700), dhead: t('dg-dhead'), profile: n('#dg-profile path'), bars: n('#dg-strikes rect'),
    strikes: (document.getElementById('dg-strikes') || {innerHTML: ''}).innerHTML.length, exp: (t('dg-expiries') || '').slice(0, 400),
    hist: (t('dg-hist') || '').slice(0, 400), histPaths: n('#dg-hist path'), estimate: (document.body.innerText.match(/estimate/gi) || []).length,
    all: document.body.innerText, hidden: [...document.querySelectorAll('section[hidden]')].map(s => s.id),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, gate: document.documentElement.classList.contains('jh-landing-on') }; }"""
LOOK_VD = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = s => document.querySelectorAll(s).length,
  rows = s => [...document.querySelectorAll(s)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  const h = document.getElementById('vd-host'), b = document.querySelector('#vd-indexes tbody tr b');
  return { ready: h && h.getAttribute('data-vd-ready'), status: t('vd-status'), tiles: (t('vd-tiles') || '').slice(0, 900),
    curve: n('#vd-curve path'), idx: n('#vd-indexes tbody tr'), first: b && b.textContent, idx0: rows('#vd-indexes tbody tr')[0] || '',
    surf: n('#vd-surface td.c'), surfText: (t('vd-surface') || '').slice(0, 300), say: t('vd-surf-say'), smile: n('#vd-smile path'), term: n('#vd-term path'),
    deltas: (t('vd-deltas') || '').slice(0, 300), skew: n('#vd-skew tbody tr'), skew0: rows('#vd-skew tbody tr')[0] || '',
    vix: n('#vd-ch-vix path'), charts: ['vix', 'vrp', 'yoy', 'ratio', 'skew', 'vvix'].filter(k => document.querySelector('#vd-ch-' + k + ' path')).length,
    vixHtml: (document.getElementById('vd-ch-vix') || {innerHTML: ''}).innerHTML.length,
    years: n('#vd-years tbody tr'), years0: rows('#vd-years tbody tr')[0] || '', yearsLast: rows('#vd-years tbody tr').slice(-1)[0] || '',
    tests: (t('vd-tests') || '').slice(0, 600), estimate: (document.body.innerText.match(/estimate/gi) || []).length,
    all: document.body.innerText, hidden: [...document.querySelectorAll('section[hidden]')].map(s => s.id),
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


def bn(x):
    return "n/a" if x is None else "$%.2fbn" % (x / 1e9)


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

        r.heading("ops 8903 - dealer gamma and the volatility desk: first live run and both pages in a real browser")
        r.section("1. the engine")
        ready = False
        while time.time() - T0 < 45 * 60:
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
            r.fail("not deployed within 45 minutes")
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
                s3.put_object(Bucket=PRIV, Key="backups/gamma-vol-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        fresh = False
        try:
            fresh = s3.head_object(Bucket=BUCKET, Key="data/dealer-gamma.json")["LastModified"].timestamp() > PUSHED.timestamp() + 300
        except Exception:  # noqa: BLE001
            pass
        if fresh:
            r.log("a run already wrote data/dealer-gamma.json; not run again")
        else:
            t = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("invoke %.0f s, function error: %s" % (time.time() - t, resp.get("FunctionError")))
            if resp.get("FunctionError"):
                r.fail(body[:1500])
                r.log(base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-2500:])
                sys.exit(1)
            out = json.loads(body)
            r.log("status %s, %s underlyings, run %s s" % (out.get("status"), out.get("underlyings"), out.get("run_seconds")))
            r.log("sources: %s" % json.dumps(out.get("sources"))[:1500])
            r.log("errors: %s" % json.dumps(out.get("errors"))[:1500])
            r.log("tail: %s" % base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-1500:])

        g = json.loads(s3.get_object(Bucket=BUCKET, Key="data/dealer-gamma.json")["Body"].read())
        v = json.loads(s3.get_object(Bucket=BUCKET, Key="data/vol-desk.json")["Body"].read())
        r.log("dealer gamma: status %s, as of %s, sources %s, errors %s" % (g.get("status"), g.get("as_of"), json.dumps(g.get("sources"))[:600], json.dumps(g.get("errors"))[:800]))
        for u in g.get("underlyings") or []:
            gx, s = u.get("gex") or {}, u.get("surface") or {}
            r.log("%-6s spot %-10s net %-9s flip %-9s callwall %-8s putwall %-8s %s vanna %s charm %s | atm30 %s rv21 %s rr25 %s vrp %s move %s exps %s n %s %s"
                  % (u["key"], u.get("spot"), bn(gx.get("net")), gx.get("flip") and round(gx["flip"], 2), gx.get("call_wall"), gx.get("put_wall"),
                     gx.get("regime"), bn(gx.get("vanna")), bn(gx.get("charm")), s.get("atm30"), u.get("rv21"), s.get("rr25"),
                     u.get("vrp"), u.get("move_day"), u.get("expiries"), u.get("contracts"), u.get("source")))
        if g.get("underlyings"):
            sp = g["underlyings"][0]
            r.log("S&P says: %s" % sp.get("says"))
            r.log("S&P 500 term: %s | deltas 30d: %s" % ((sp.get("surface") or {}).get("term"), ((sp.get("surface") or {}).get("deltas") or [None] * 3)[2:3]))
        r.log("vol desk now: %s" % json.dumps(v.get("now")))
        r.log("spot curve: %s | futures %s | read %s" % (v["curves"].get("now"), [(f["sym"], f["px"]) for f in v.get("futures") or []], v.get("futures_read")))
        for x in (v.get("indexes") or [])[:26]:
            r.log("%-7s %-30s %s since %s pct %s yoy %s" % (x["sym"], x["name"], x["last"], x["since"], x["pct"], x["yoy"]))
        r.log("deciles %s | backwardation %s | contango %s" % (json.dumps(v["tests"]["deciles"])[:1200], v["tests"]["backwardation"], v["tests"]["contango"]))
        r.log("years (premium earned): %s" % [(y["y"], y["avg"]) for y in v["years"][:6]])
        ok_chains = check(g.get("status") == "ok" and len(g.get("underlyings") or []) >= 5, "dealer gamma from live chains: status %s, %s markets" % (g.get("status"), len(g.get("underlyings") or [])))
        check(bool(g.get("underlyings")) and g["underlyings"][0]["key"] == "SP500", "S&P 500 first on the dealer board")
        check(v["indexes"][0]["sym"] == "VIX" and v["indexes"][0]["since"] <= "1990-12-31", "VIX first, record since %s" % v["indexes"][0]["since"])
        check(len(v.get("years") or []) >= 30, "%s years of the premium" % len(v.get("years") or []))
        if not ok_chains:
            r.warn("no live chains from AWS: the pages still draw the volatility desk; dealer gamma needs another lane")

        r.section("2. the site serves the pages")
        page_ok = False
        for _ in range(40):
            try:
                a = fetch(BASE + "/dealer-gamma.html?t=%d" % (time.time() * 1000))
                b = fetch(BASE + "/vol-desk.html?t=%d" % (time.time() * 1000))
                if 'id="dg-board"' in a and 'id="vd-surface"' in b:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(page_ok, "the site serves dealer-gamma.html and vol-desk.html"):
            sys.exit(1)
        A = load("ops_6846")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def until(page, js, test, tries=60, step=500):
                x = look(page, js)
                for _ in range(tries):
                    if test(x):
                        return x
                    page.wait_for_timeout(step)
                    x = look(page, js)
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
                return [w for w in ("NaN", "undefined", "object Object") if w in (text or "")]

            r.section("3. desktop: dealer gamma")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/dealer-gamma.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, LOOK_DG, lambda x: x.get("ready") == "1")
            r.log("status: %s" % x.get("status"))
            r.log("lead: %s" % x.get("lead"))
            r.log("row 1: %s" % x.get("row0"))
            r.log("row 2: %s" % x.get("row1"))
            r.log("tiles: %s" % x.get("tiles"))
            r.log("detail: %s | expiries: %s" % (x.get("dhead"), x.get("exp")))
            r.log("history: %s" % x.get("hist"))
            check(not bad_words(x.get("all")), "no NaN / undefined on the page (%s)" % bad_words(x.get("all")))
            if ok_chains:
                check(x.get("first") == "SP500" and (x.get("rows") or 0) >= 5, "board: %s markets, first %s" % (x.get("rows"), x.get("first")))
                check((x.get("profile") or 0) >= 2 and (x.get("bars") or 0) >= 20, "profile %s paths, strikes %s bars" % (x.get("profile"), x.get("bars")))
                check((x.get("estimate") or 0) >= 2, "estimates labelled (%s times)" % x.get("estimate"))
                snap(page, "dg-1-lead", "#s-lead")
                snap(page, "dg-2-board", "#s-board")
                snap(page, "dg-3-detail", "#s-detail")
                html0 = x.get("strikes")
                click(page, '[data-view="oi"]')
                y = look(page, LOOK_DG)
                check(y.get("strikes") != html0, "open interest view redraws the strike chart")
                snap(page, "dg-4-oi", "#s-detail")
                click(page, '#dg-board tbody tr:nth-child(2)')
                y2 = look(page, LOOK_DG)
                check(y2.get("dhead") != x.get("dhead"), "picking the second market opens its detail: %s" % (y2.get("dhead") or "")[:120])
                snap(page, "dg-5-second", "#s-detail")
                snap(page, "dg-6-history", "#s-hist")
            else:
                snap(page, "dg-1-waiting", "#s-lead")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. desktop: volatility desk")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/vol-desk.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, LOOK_VD, lambda x: x.get("ready") == "1" and (x.get("charts") or 0) >= 4)
            r.log("status: %s" % x.get("status"))
            r.log("tiles: %s" % x.get("tiles"))
            r.log("index 1: %s" % x.get("idx0"))
            r.log("surface: %s | %s" % (x.get("say"), x.get("surfText")))
            r.log("deltas: %s" % x.get("deltas"))
            r.log("skew row 1: %s" % x.get("skew0"))
            r.log("years: %s ... %s" % (x.get("years0"), x.get("yearsLast")))
            r.log("tests: %s" % x.get("tests"))
            check(not bad_words(x.get("all")), "no NaN / undefined on the page (%s)" % bad_words(x.get("all")))
            check(x.get("first") == "VIX" and (x.get("idx") or 0) >= 8, "index list: %s rows, first %s" % (x.get("idx"), x.get("first")))
            check((x.get("curve") or 0) >= 1, "VIX curve drawn (%s paths)" % x.get("curve"))
            check((x.get("charts") or 0) >= 5, "%s of 6 history charts drawn" % x.get("charts"))
            check((x.get("years") or 0) >= 30 and (x.get("yearsLast") or "").startswith("199"), "year grid: %s years, oldest %s" % (x.get("years"), (x.get("yearsLast") or "")[:20]))
            if ok_chains:
                check((x.get("surf") or 0) >= 20 and (x.get("smile") or 0) >= 1 and (x.get("term") or 0) >= 1, "surface %s cells, smile %s, term %s" % (x.get("surf"), x.get("smile"), x.get("term")))
                check((x.get("skew") or 0) >= 5 and "S&P" in (x.get("skew0") or ""), "skew board %s rows, first %s" % (x.get("skew"), (x.get("skew0") or "")[:40]))
            snap(page, "vd-1-now", "#s-now")
            snap(page, "vd-2-curve", "#s-curve")
            snap(page, "vd-3-indexes", "#s-indexes")
            snap(page, "vd-4-surface", "#s-surface")
            if ok_chains:
                # the second button is the S&P 500 index alone, whose surface is the combined one's; SPY (third) differs
                click(page, "#vd-surf-pick button:nth-child(3)")
                y = look(page, LOOK_VD)
                check(y.get("surfText") != x.get("surfText"), "third market's surface: %s" % (y.get("say") or "")[:120])
                snap(page, "vd-5-surface-2", "#s-surface")
            snap(page, "vd-6-skew", "#s-skew")
            click(page, '[data-span="5y"]')        # the page opens on the whole record (MAX)
            y = look(page, LOOK_VD)
            check(y.get("vixHtml") != x.get("vixHtml"), "five-year span redraws the history charts")
            click(page, '[data-span="max"]')
            snap(page, "vd-7-history", "#s-history")
            click(page, '[data-years="vix"]')
            y2 = look(page, LOOK_VD)
            check(y2.get("years0") != x.get("years0"), "VIX by month view: %s" % (y2.get("years0") or "")[:100])
            snap(page, "vd-8-years", "#s-years")
            snap(page, "vd-9-tests", "#s-tests")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs2, "no script error on the page%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()

            r.section("5. a phone's width")
            for path, js, sel, nm in (("dealer-gamma.html", LOOK_DG, "#s-board", "dg"), ("vol-desk.html", LOOK_VD, "#s-surface", "vd")):
                ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs3 = []
                page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
                page.goto("%s/%s?nocache=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                y = until(page, js, lambda y: y.get("ready") == "1")
                check(y.get("wide", 1) <= 0, "%s on a phone: nothing runs off the side (%s px)" % (path, y.get("wide")))
                snap(page, nm + "-phone-top", None, quality=55)
                snap(page, nm + "-phone-mid", sel, quality=55)
                check(not errs3, "%s on a phone: no script error%s" % (path, (": " + "; ".join(errs3[:3])) if errs3 else ""))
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
        r.ok("both pages work on the live site: %s/dealer-gamma.html and %s/vol-desk.html" % (BASE, BASE))


if __name__ == "__main__":
    main()
