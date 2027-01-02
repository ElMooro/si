#!/usr/bin/env python3
"""ops 8071 - justhodl-retail-flow 1.0.0: first run, then the retail trading page on the live site in a real browser.
Khalid, 2026-12-16: "Make sure retail gets its own engine and page and heatmap with are they buying what are they
selling. Where are they capitulating. Stocks, etfs, crypto, metal concentration. Make this engine is accessible from
bloomberg go".

  0. waits for the deploy, checks the daily schedule exists, runs the engine once (asynchronous, polled in S3) and reads
     back its status: "live" once Nasdaq answers, "waiting" while Nasdaq still has the account locked
  1. the raw bank stays private: rtat-bank/ is not readable from the internet, and no public document holds the
     tracker's raw columns
  2. the site serves retail-flow.html, jh-retail-flow.js and the GO commands (RTAT, RTMAP, RTCAP)
  3. desktop width: the page in either state; when live every view of the heat map, the boards, the history grid and a
     ticker are clicked; no script error
  4. a phone's width
Screenshots kept in the report (SHOT blocks). Writes only what the engine's own run writes.
"""
from pathlib import Path
from datetime import datetime, timezone
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8071_retail_flow_first_run_and_browser_proof"
BUCKET, FN, KEY = "justhodl-dashboard-live", "justhodl-retail-flow", "data/retail-flow.json"
SCHEDULE = "justhodl-retail-flow-daily"
PUSHED = datetime(2026, 12, 16, 3, 8, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const shown = id => { const e = document.getElementById(id); return !!(e && !e.hidden && e.offsetParent !== null); };
  return { status: (t('rf-status') || '').slice(0, 500), waiting: shown('rf-waiting'), liveShown: ['s-glance', 's-heat', 's-boards', 's-history'].filter(shown),
    tiles: n('#rf-tiles .ws-tile'), tilesText: (t('rf-tiles') || '').slice(0, 600),
    board: [...document.querySelectorAll('#rf-board tbody tr')].map(r => r.innerText.replace(/\\s+/g, ' ').slice(0, 70)),
    mapTiles: n('#rf-map [data-rf-tip]'), mapFirst: [...document.querySelectorAll('#rf-map [data-rf-tip]')].slice(0, 5).map(e => e.getAttribute('data-rf-tip').slice(0, 60)),
    extremes: (t('rf-extremes') || '').slice(0, 500), states: (t('rf-states') || '').slice(0, 300),
    listRows: n('#rf-list tbody tr'), listFirst: [...document.querySelectorAll('#rf-list tbody tr')].slice(0, 4).map(r => r.innerText.replace(/\\s+/g, ' ').slice(0, 60)),
    gridRects: n('#rf-hgrid rect'), gridYears: [...document.querySelectorAll('#rf-hgrid text.rf-ax')].map(e => e.textContent).slice(0, 3),
    charts: n('svg[data-mc-chart]'), conc: (t('rf-conc') || '').slice(0, 300), research: (t('rf-research') || '').slice(0, 300),
    tk: (t('rf-tk') || '').slice(0, 300), tkTitle: t('rf-tk-title'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, hash: location.hash }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def status_of(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception as e:  # noqa: BLE001
        return str(e)[:80]


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 8071 - retail trading engine: first run, and the live page in a real browser")
        r.section("0. engine")
        ready = False
        while time.time() - T0 < 30 * 60:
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
        if not check(ready, "the engine is deployed"):
            sys.exit(1)
        try:
            s = sch.get_schedule(Name=SCHEDULE)
            check(s.get("State") == "ENABLED" and "50 11" in s.get("ScheduleExpression", ""), "daily schedule %s: %s %s" % (SCHEDULE, s.get("ScheduleExpression"), s.get("State")))
        except Exception as e:  # noqa: BLE001
            check(False, "daily schedule %s readable: %s" % (SCHEDULE, str(e)[:200]))
        start = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"budget_s": 840}')
        doc = None
        while time.time() - T0 < 50 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=KEY)["LastModified"].timestamp() > start:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(doc is not None, "the engine wrote %s" % KEY):
            sys.exit(1)
        status = doc.get("status")
        r.kv(status=status, version=doc.get("version"), as_of=doc.get("as_of") or "none", note=(doc.get("status_note") or "")[:300])
        for line in (doc.get("run") or {}).get("logs") or []:
            r.log(line)
        try:
            st = json.loads(__import__("gzip").decompress(s3.get_object(Bucket=BUCKET, Key="rtat-bank/_state.json.gz")["Body"].read()))
            r.log("private state: access %s; last day %s; years %s" % (json.dumps(st.get("access")), st.get("last_day"), json.dumps(st.get("years"))[:600]))
        except Exception as e:  # noqa: BLE001
            r.log("private state not read: %s" % str(e)[:120])
        live = status in ("live", "partial")
        if live:
            c = doc.get("coverage") or {}
            r.kv(first_day=c.get("first_day"), last_day=c.get("last_day"), days=c.get("days"), tickers=c.get("tickers_today"), years=",".join(c.get("years") or []))
            check(len(doc.get("tiles") or []) > 50, "heat map tiles: %d" % len(doc.get("tiles") or []))
            check([g["key"] for g in doc.get("groups") or []][:3] == ["all", "stocks", "sp500"], "groups present")
            r.log("headline: %s" % json.dumps(doc.get("headline"))[:800])
            for k, rows in (doc.get("lists") or {}).items():
                r.log("list %s %d: %s" % (k, len(rows), ", ".join(x[0] for x in rows[:12])))
        else:
            check(status == "waiting" and "lock" in (doc.get("status_note") or ""), "waiting while Nasdaq has the account locked: %s" % doc.get("status_note"))

        r.section("1. the raw bank stays private")
        for k in ("rtat-bank/_state.json.gz", "rtat-bank/_tdocs.json.gz"):
            code = status_of("https://%s.s3.amazonaws.com/%s" % (BUCKET, k))
            check(code in (403, 404), "%s not readable from the internet (%s)" % (k, code))
        public = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/retail-flow").get("Contents") or []
        r.log("public documents: %d" % len(public))
        raw_ok = True
        for o in public[:40]:
            body = s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()
            if b'"activity":' in body and b'"sentiment":' in body:
                raw_ok = False
                r.log("raw columns in %s" % o["Key"])
        check(raw_ok, "no public document holds the tracker's raw columns")

        r.section("2. the site serves the page and GO")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/retail-flow.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-retail-flow\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-retail-flow.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
                if 'id="rf-host"' in html and "JHRetailFlow" in js and '"RTAT"' in go and '"RTMAP"' in go and '"RTCAP"' in go:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves retail-flow.html, its script and the GO commands RTAT, RTMAP, RTCAP"):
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

            def click(page, sel):
                page.evaluate("(s) => { const e = document.querySelector(s); if (e) { e.scrollIntoView({ block: 'center' }); e.click(); } }", sel)

            def snap(page, name, sel=None, quality=55):
                if sel:
                    page.evaluate("(s) => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", sel)
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("3. desktop width")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/retail-flow.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: (x.get("status") or "").startswith(("Waiting", "Retail on", "The reading")))
            r.log("status: %s" % x.get("status"))
            if not live:
                check(x.get("waiting") and not x.get("liveShown"), "waiting state: explains what loads once Nasdaq answers, no empty blocks (%s)" % x.get("liveShown"))
                check("Waiting on Nasdaq" in (x.get("status") or "") and "lock" in (x.get("status") or ""), "status names the Nasdaq lock")
                snap(page, "1-waiting")
            else:
                x = until(page, lambda x: (x.get("mapTiles") or 0) > 20 and (x.get("gridRects") or 0) > 50)
                r.log("tiles: %s" % x.get("tilesText"))
                check(x.get("tiles") == 5, "five glance tiles")
                check((x.get("board") or [""])[0].startswith("S&P 500 stocks"), "group board, S&P 500 stocks first: %s" % (x.get("board") or [])[:4])
                check((x.get("mapTiles") or 0) > 50, "heat map: %s tiles, first %s" % (x.get("mapTiles"), x.get("mapFirst")))
                check((x.get("gridYears") or ["x"])[0] in ("2016", "2017"), "history grid from 2016: %s, %s cells" % (x.get("gridYears"), x.get("gridRects")))
                check((x.get("charts") or 0) >= 3, "month-by-month charts drawn: %s" % x.get("charts"))
                r.log("extremes: %s" % x.get("extremes"))
                r.log("states: %s" % x.get("states"))
                r.log("research: %s" % x.get("research"))
                snap(page, "1-glance")
                snap(page, "2-groups", "#s-groups")
                for i, v in enumerate(["sen", "z", "state", "sm"]):
                    click(page, '[data-rf-view="%s"]' % v)
                    page.wait_for_timeout(500)
                    snap(page, "3-map-%d-%s" % (i, v), "#s-heat")
                click(page, '[data-rf-focus="Crypto"]')
                page.wait_for_timeout(500)
                snap(page, "4-map-crypto", "#s-heat")
                click(page, '[data-rf-focus="all"]')
                snap(page, "5-capitulation", "#s-capitulation")
                y = look(page)
                check((y.get("listRows") or 0) > 5 and "SPY" in ((y.get("listFirst") or [""])[0]), "boards: SPY first, then leaders: %s" % (y.get("listFirst") or []))
                for k in ("capitulating", "selling"):
                    click(page, '[data-rf-list="%s"]' % k)
                    page.wait_for_timeout(400)
                    r.log("board %s: %s" % (k, look(page).get("listFirst")))
                snap(page, "6-boards", "#s-boards")
                click(page, '[data-rf-grid="sen_yoy"]')
                page.wait_for_timeout(500)
                snap(page, "7-history", "#s-history")
                snap(page, "8-conc", "#s-conc")
                click(page, '#rf-map [data-rf-t]')
                y = until(page, lambda y: (y.get("hash") or "").startswith("#t=") and "Net buying" in (y.get("tk") or ""), tries=20)
                check((y.get("hash") or "").startswith("#t=") and "Net buying" in (y.get("tk") or ""), "a heat map tile opens that name's page: %s %s" % (y.get("hash"), (y.get("tk") or "")[:120]))
                snap(page, "9-ticker", "#s-ticker")
                snap(page, "10-research", "#s-research")
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/retail-flow.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: (y.get("status") or "").startswith(("Waiting", "Retail on")))
            page.wait_for_timeout(1500)
            y = look(page)
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "11-phone", quality=50)
            if live:
                snap(page, "12-phone-heat", "#s-heat", quality=50)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots), state="live" if live else "waiting")
        if not fails:
            r.ok("retail trading page works on the live site: %s/retail-flow.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
