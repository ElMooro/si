#!/usr/bin/env python3
"""ops 8028 - rerun and live proof of justhodl-earnings-season 1.0.0 (Khalid, 2026-12-16: "add whatever popular features from hedge
fund and institutional systems to my system"): the S&P 500 earnings season scorecard.

  1. waits for the deploy of the 67-day season rule (fast November-quarter reporters count in Q4)
  2. runs the engine again and reads back the latest seasons
  3. earnings-season.html in a real browser at desktop and phone width: every section draws, the S&P 500 is the first
     row of the sector and company tables, black background, nothing off the side, no script error. Screenshots in the
     report (SHOT blocks).
Writes only what the engine's own run writes.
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

NAME = "ops_8028_earnings_season_live_proof"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-earnings-season", "justhodl-earnings-season-daily"
DOC = "data/earnings-season.json"
PUSHED = datetime(2026, 12, 16, 7, 45, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()

LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const firstRow = s => { const r = document.querySelector(s + ' tbody tr'); return r ? (r.className + '|' + r.innerText.replace(/\\s+/g, ' ').slice(0, 40)) : null; };
  return { status: (t('es-status') || '').slice(0, 400), chips: n('#es-season .es-chip'), tiles: n('#es-tiles .es-tile'), tileText: (t('es-tiles') || '').slice(0, 500),
    cardRows: n('#es-card tbody tr'), histSvg: n('#es-hist svg'), histNote: (t('es-hist-note') || '').slice(0, 200),
    secRows: n('#es-sectors tbody tr'), secFirst: firstRow('#es-sectors'), secHead: [...document.querySelectorAll('#es-sectors thead th')].map(e => e.innerText.trim()).slice(0, 14),
    coRows: n('#es-companies tbody tr'), coFirst: firstRow('#es-companies'), coSecond: (document.querySelector('#es-companies tbody tr[data-t]') || {getAttribute: () => null}).getAttribute('data-t'),
    coming: n('#es-coming .es-day'), comingText: (t('es-coming') || '').slice(0, 300), streaks: (t('es-streaks') || '').slice(0, 200),
    yearsRows: n('#es-years tbody tr'), years1996: /\\b1996\\b/.test(t('es-years') || ''), method: (t('es-method') || '').slice(0, 200),
    bg: getComputedStyle(document.body).backgroundColor, htmlBg: getComputedStyle(document.documentElement).backgroundColor,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""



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
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        r.section("1. deploy and schedule")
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
        r.section("2. run on the 67-day season rule")
        logs = boto3.client("logs", region_name="us-east-1")
        doc, start = None, time.time()
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 13 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(20)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-40:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:500]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if doc:
                break
            r.warn("run %d wrote no document in 13 minutes; running again (the bank keeps what the first run read)" % attempt)
        if not check(bool(doc), "the engine wrote data/earnings-season.json"):
            sys.exit(1)
        c = doc.get("coverage") or {}
        r.log("coverage: " + json.dumps(c))
        check((c.get("with_history") or 0) >= 480, "members with earnings history: %s of %s" % (c.get("with_history"), c.get("members_now")))
        r.log("former members read: %s of %s" % (c.get("former_members_read"), c.get("former_members")))
        r.heading("seasons, newest first")
        for s in doc["seasons"][::-1][:12]:
            r.log("%s: %s of %s members reported; EPS beat %s%% (5y avg %s), revenue beat %s%%, EPS surprise median %s%% avg %s%%, revenue surprise %s%%, revenue growth %s%% (n %s), EPS growing %s%%, reaction beat %s miss %s (n %s)" % (
                s["label"], s["n"], s["members"], s["eps_beat"], (s.get("avg5") or {}).get("eps_beat"), s["rev_beat"], s["eps_surp_med"],
                s["eps_surp_avg"], s["rev_surp"], s["rev_growth"], s["rev_growth_n"], s["eps_growing"], s["react_beat"], s["react_miss"], s["react_n"]))
        r.heading("coverage by year")
        for s in doc["seasons"]:
            if s["key"].endswith("Q1") or s["key"] == doc["seasons"][0]["key"]:
                r.log("%s: %s of %s members, EPS beat %s%%, revenue beat %s%% (n %s)" % (s["label"], s["n"], s["members"], s["eps_beat"], s["rev_beat"], s["rev_n"]))
        r.log("years: " + json.dumps(doc["years"])[:3000])
        r.log("first companies: " + json.dumps(doc["companies"][:5])[:2500])
        r.log("coming: " + json.dumps(doc.get("coming"))[:1500])
        r.log("streaks: " + json.dumps(doc.get("streaks"))[:800])
        last = doc["last"] or {}
        now = doc.get("now") or {}
        r.log("running season %s: %s reports" % (doc.get("current_label"), now.get("n")))

        r.section("3. the live page in a real browser")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/earnings-season.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-earnings-season\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-earnings-season.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                if 'id="es-sectors"' in html and "JHEarningsSeason" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves earnings-season.html and its script"):
            sys.exit(1)
        go = fetch(BASE + "/jh-chart-bbgo.js?t=%d" % (time.time() * 1000))
        check('"EPSS"' in go and '"ESEC"' in go, "Bloomberg GO knows EPSS and ESEC")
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

            def until(page, test, tries=80, step=500):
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
                    page.wait_for_timeout(500)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/earnings-season.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                x = until(page, lambda x: x.get("tiles") and x.get("histSvg") and x.get("coRows") and x.get("yearsRows"))
                r.log("%s: %s" % (label, json.dumps(x)[:2500]))
                check((x.get("tiles") or 0) >= 6 and (x.get("cardRows") or 0) >= 8 and (x.get("histSvg") or 0) >= 1,
                      "%s: %s tiles, scorecard %s rows, history chart" % (label, x.get("tiles"), x.get("cardRows")))
                check((x.get("secFirst") or "").startswith("bench|S&P 500") and (x.get("coFirst") or "").startswith("bench|S&P 500"),
                      "%s: the S&P 500 is the first row of the sector and company tables (%s / %s)" % (label, x.get("secFirst"), x.get("coFirst")))
                check(x.get("coSecond") in ("NVDA", "AAPL", "MSFT", "GOOGL", "GOOG", "AMZN"), "%s: largest company next: %s" % (label, x.get("coSecond")))
                check((x.get("secRows") or 0) >= 11 and (x.get("coRows") or 0) >= 50, "%s: %s sector rows, %s company rows" % (label, x.get("secRows"), x.get("coRows")))
                check(x.get("years1996"), "%s: years table reaches 1996" % label)
                check(x.get("bg") in ("rgb(0, 0, 0)", "rgba(0, 0, 0, 0)") and x.get("htmlBg") == "rgb(0, 0, 0)", "%s: black background (%s / %s)" % (label, x.get("bg"), x.get("htmlBg")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                if label == "desktop":
                    snap(page, "01-desktop-top")
                    snap(page, "02-desktop-history", "#s-history")
                    page.evaluate("() => { const b = document.querySelector('#es-hkey [data-yoy]'); if (b) b.click(); }")
                    page.wait_for_timeout(600)
                    snap(page, "03-desktop-history-yoy", "#s-history")
                    snap(page, "04-desktop-sectors", "#s-sectors")
                    snap(page, "05-desktop-companies", "#s-companies")
                    snap(page, "06-desktop-coming", "#s-coming")
                    snap(page, "07-desktop-years", "#s-years")
                else:
                    snap(page, "11-phone-top", quality=50)
                    snap(page, "12-phone-sectors", "#s-sectors", quality=50)
                    snap(page, "13-phone-companies", "#s-companies", quality=50)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("earnings season scorecard live: %s/earnings-season.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
