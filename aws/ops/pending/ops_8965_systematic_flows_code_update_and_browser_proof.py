#!/usr/bin/env python3
"""ops 8965 - justhodl-systematic-flows 1.1.0 run, then the live page in a real browser (desktop and a phone's width).

Khalid, 2026-12-17: "I like these build all of them" (items 2, 3 and 5 here: CTA trend positioning with trigger levels,
vol-control and risk-parity exposure with forced selling if volatility jumps, and a systematic flow calendar with dollar
sizes). 1.1.0: option chains come from the dealer gamma engine's bank or Yahoo when Cboe turns Lambda away (1.0.0 had
none), pensions are sized from defined-benefit plans only, and index changes show the money tracking the index.

  1. puts the 1.1.0 code in place, runs the engine once without a graded signal (asynchronous invoke, polled in S3), logs the result
  2. desktop: every section drawn, S&P 500 first on the CTA board, buttons redraw, estimates labelled, no script error
  3. a phone's width: nothing off the side; no script error

The engine code is put in place by this op (the deploy queue is about three hours long).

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
NAME = "ops_8965_systematic_flows_code_update_and_browser_proof"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-systematic-flows"
DOC = "data/systematic-flows.json"
PUSHED = datetime(2026, 12, 17, 6, 40, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
  rows = sel => [...document.querySelectorAll(sel)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  const h = document.getElementById('sf-host');
  return { ready: h && h.getAttribute('data-sf-ready'), status: t('sf-status'), lead: (t('sf-lead') || '').slice(0, 1500),
    board: n('#sf-board tr[data-mk]'), board0: (document.querySelector('#sf-board tr[data-mk]') || {getAttribute: () => null}).getAttribute('data-mk'),
    boardRow0: (rows('#sf-board tr[data-mk]')[0] || ''), classes: (t('sf-classes') || '').slice(0, 600), ladder: n('#sf-ladder tbody tr'),
    hm: n('#sf-hm tbody tr'), hmText: (() => { const e = document.querySelector('#sf-hm tbody'); if (!e) return ''; const h = e.innerHTML; let k = 0; for (let i = 0; i < h.length; i++) k = (k * 31 + h.charCodeAt(i)) | 0; return h.length + ':' + k; })(), hm0: (rows('#sf-hm tbody tr')[0] || '').slice(0, 60),
    grid: n('#sf-grid tbody tr'), gridLast: (rows('#sf-grid tbody tr').slice(-1)[0] || '').slice(0, 80), grid0: (rows('#sf-grid tbody tr')[0] || '').slice(0, 120),
    charts: n('#sf-host svg.ct-svg'), chartN: (document.querySelector('#sf-ch-cta svg') || {getAttribute: () => null}).getAttribute('data-n'),
    vc: (t('sf-vc-tiles') || '').slice(0, 500), vcRows: n('#sf-vc tbody tr'), rp: (t('sf-rp') || '').slice(0, 500), rpRows: n('#sf-rp tbody tr'),
    cal: n('#sf-cal tbody tr'), cal0: (rows('#sf-cal tbody tr')[0] || ''), bb: n('#sf-bb-top tbody tr'), bb0: (rows('#sf-bb-top tbody tr')[0] || ''),
    pen: (t('sf-pen-tiles') || '').slice(0, 400), idx: (t('sf-idx') || '').slice(0, 500), opt: n('#sf-opt tbody tr'), method: (t('sf-method') || '').length,
    estimate: (document.body.innerText.match(/estimate/gi) || []).length,
    all: document.body.innerText,
    hidden: [...document.querySelectorAll('#sf-host section[hidden]')].map(s => s.id),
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
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 8965 - systematic flows 1.1.0: live run and the page in a real browser")
        r.section("1. the engine")
        # The deploy queue holds 20+ runs ahead of 1.1.0 (about three hours), so this puts the tested 1.1.0 code in place
        # the way deploy-lambdas packs it (aws/shared modules, then the engine's own source). Code only; settings,
        # schedule and permissions stay as the deploy left them. The queued push deploy later writes the same code.
        import _lambda_deploy_helpers as H
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        r.log("zip %d bytes" % len(z))
        for attempt in range(8):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(20)
        at = None
        for _ in range(60):
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            if cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active":
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                break
            time.sleep(5)
        if not check(at is not None and at > PUSHED, "1.1.0 code in place (%s, %s MB, %s s)" % (at, cfg.get("MemorySize"), cfg.get("Timeout"))):
            sys.exit(1)
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-systematic-flows-daily")
            r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        d = None
        try:
            h = s3.head_object(Bucket=BUCKET, Key=DOC)
            if h["LastModified"].timestamp() > at.timestamp() + 60:
                d0 = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                if d0.get("version") == "1.1.0":
                    d = d0
                    r.log("a 1.1.0 run already wrote %s at %s" % (DOC, h["LastModified"]))
        except Exception:  # noqa: BLE001
            pass
        if d is None:
            start = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"no_signal": true}')
            while time.time() - start < 14 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > start:
                        d = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(15)
            try:
                ev = boto3.client("logs", region_name="us-east-1").filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(start * 1000) - 5000)["events"]
                for e in ev[-80:]:
                    msg = e["message"].strip()
                    if msg and not msg.startswith(("START", "END")):
                        r.log("log: " + msg[:1500])
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
        if not check(d is not None, "the engine wrote %s" % DOC):
            sys.exit(1)
        r.log("version %s, as of %s, %s s" % (d.get("version"), d.get("as_of"), d.get("run_seconds")))
        r.log("lead " + json.dumps(d["lead"])[:2000])
        for m in d["cta"]["markets"]:
            r.log("%s %s pos %s (1w %s, 1m %s, 1y %s) %s $%sbn vol %s%% flip %s first %s cftc %s" % (
                m["id"], m["date"], m["pos"], m["pos_1w"], m["pos_1m"], m.get("pos_1y"), m["state"], m["notional_bn"], m["vol_pct"],
                json.dumps(m.get("flip")), m["first"], json.dumps(m.get("cftc"))))
        r.log("classes " + json.dumps(d["cta"]["classes"]))
        r.log("ladder " + json.dumps(d["cta"]["ladder"]))
        r.log("model " + json.dumps(d["cta"]["model"])[:600] + " | fund check " + json.dumps(d["cta"]["fund_check"]))
        r.log("vol control " + json.dumps({k: v for k, v in d["vol_control"].items() if k != "history"})[:1800])
        r.log("risk parity " + json.dumps({k: v for k, v in d["risk_parity"].items() if k != "history"})[:1800] + " | check " + json.dumps(d.get("rp_check")))
        cal = d["calendar"]
        for e in cal["events"][:30]:
            r.log("event %s %s %s $%sbn %s" % (e["date"], e["kind"], e["title"], e.get("size_bn"), (e.get("note") or "")[:160]))
        r.log("buyback " + json.dumps({k: v for k, v in cal["buyback"].items() if k not in ("days", "top")}) + " top " + json.dumps(cal["buyback"]["top"][:5]))
        r.log("pension " + json.dumps({k: v for k, v in cal["pension"].items() if k != "history"}))
        r.log("index funds " + json.dumps({k: {x: v.get(x) for x in ("label", "aum_bn", "funds")} for k, v in cal["index_funds"].items()}))
        r.log("assumptions " + json.dumps(d["assumptions"]) + " | sources " + json.dumps(d["sources"].get("inputs"))[:1200])
        check(d["cta"]["markets"][0]["id"] == "SPX", "S&P 500 first on the CTA board")
        check(len(d["cta"]["markets"]) >= 25, "%s markets" % len(d["cta"]["markets"]))
        check(d["cta"]["markets"][0]["first"] <= "1996-12-31", "S&P 500 history from %s" % d["cta"]["markets"][0]["first"])
        check(d["as_of"] >= "2026-12-10", "prices as of %s" % d["as_of"])
        check(len(cal["events"]) >= 5, "%s calendar events" % len(cal["events"]))
        check(d.get("version") == "1.1.0", "engine version %s" % d.get("version"))
        r.log("option chains " + json.dumps(d["sources"].get("options")))
        for u, ex in (cal.get("options") or {}).items():
            r.log("expiries %s: %s" % (u, json.dumps(dict(list(ex.items())[:8]))))
        check(len(cal.get("options") or {}) >= 2, "option chains read for %s" % sorted((cal.get("options") or {}).keys()))
        check(any(e["kind"] == "opex" and e.get("size_bn") for e in cal["events"]), "an options expiry carries a dollar size")
        pa = d["assumptions"].get("pension_assets_bn") or 0
        check(8000 <= pa <= 20000 and not (d["assumptions"].get("pension_source") or {}).get("assumed"),
              "pension money sized at $%sbn, %s%% stocks (%s)" % (pa, d["assumptions"].get("pension_eq_share_pct"), json.dumps(d["assumptions"].get("pension_source"))))

        r.section("2. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/systematic-flows.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-systematic-flows.js?t=%d" % (time.time() * 1000))
                if 'id="sf-board"' in html and "newest weeks in view" in js and "#sf-rp-check" in html:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves systematic-flows.html and its script"):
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

            def until(page, test, tries=60, step=500):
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

            r.section("3. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/systematic-flows.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("ready") == "1" and (x.get("charts") or 0) >= 6 and x.get("hm"))
            r.log("status: %s" % x.get("status"))
            r.log("lead: %s" % x.get("lead"))
            r.log("board first row: %s" % x.get("boardRow0"))
            r.log("classes: %s" % x.get("classes"))
            r.log("vol control: %s" % x.get("vc"))
            r.log("risk parity: %s" % x.get("rp"))
            r.log("first event: %s | first buyback row: %s" % (x.get("cal0"), x.get("bb0")))
            r.log("pension: %s | index funds: %s" % (x.get("pen"), x.get("idx")))
            text = x.get("all") or ""
            bad = [w for w in ("NaN", "undefined", "object Object") if w in text]
            check(not bad, "no NaN / undefined on the page (%s)" % bad)
            check(x.get("board0") == "SPX" and (x.get("board") or 0) >= 25, "CTA board: %s markets, first %s" % (x.get("board"), x.get("board0")))
            check((x.get("ladder") or 0) >= 5, "trigger ladder: %s rows" % x.get("ladder"))
            check((x.get("hm") or 0) >= 25 and "S&P 500" in (x.get("hm0") or ""), "heat map: %s rows, first %s" % (x.get("hm"), x.get("hm0")))
            check((x.get("grid") or 0) >= 28 and (x.get("gridLast") or "").startswith("199"), "S&P 500 year grid: %s years, oldest %s" % (x.get("grid"), x.get("gridLast")))
            check((x.get("charts") or 0) >= 8, "%s charts drawn (%s points in the CTA chart)" % (x.get("charts"), x.get("chartN")))
            check((x.get("vcRows") or 0) >= 3 and (x.get("rpRows") or 0) >= 3, "vol control %s rows, risk parity %s rows" % (x.get("vcRows"), x.get("rpRows")))
            check((x.get("cal") or 0) >= 5 and (x.get("bb") or 0) >= 5 and (x.get("opt") or 0) >= 1, "calendar %s events, buybacks %s, expiries %s" % (x.get("cal"), x.get("bb"), x.get("opt")))
            check("tracking $" in (x.get("all") or ""), "index changes show the money tracking the index")
            check("S&P 500 index (SPX)" in (x.get("all") or ""), "the S&P 500 index chain shows in options expiry")
            check((x.get("estimate") or 0) >= 5, "estimates labelled (%s times)" % x.get("estimate"))
            check(not x.get("hidden"), "every section shown (hidden: %s)" % x.get("hidden"))
            snap(page, "1-lead", "#sf-status")
            snap(page, "2-cta", "#s-cta")
            snap(page, "3-ladder", "#s-ladder")
            snap(page, "4-heat", "#s-heat")
            click(page, '[data-hm="yoy"]')
            y = look(page)
            check(y.get("hmText") != x.get("hmText"), "change on a year redraws the heat map")
            click(page, '[data-gm="cls:bd"]')
            y2 = look(page)
            check(y2.get("grid0") != x.get("grid0"), "government bonds' year grid: %s" % (y2.get("grid0") or "")[:100])
            snap(page, "5-heat-yoy", "#s-heat")
            click(page, '[data-cl="cm"]')
            y3 = look(page)
            check(y3.get("board0") != "SPX" and (y3.get("board") or 0) >= 3, "commodities only: %s rows, first %s" % (y3.get("board"), y3.get("board0")))
            click(page, '[data-sp="5"]')
            y4 = look(page)
            check(y4.get("chartN") != x.get("chartN"), "5 years redraws the charts (%s points)" % y4.get("chartN"))
            snap(page, "6-history", "#s-history")
            snap(page, "7-vol-control", "#s-vc")
            snap(page, "8-risk-parity", "#s-rp")
            click(page, '[data-ck="buyback"]')
            y5 = look(page)
            check(y5.get("cal") != x.get("cal") or "uyback" in (y5.get("cal0") or ""), "buyback filter: %s rows, first %s" % (y5.get("cal"), (y5.get("cal0") or "")[:100]))
            snap(page, "9-calendar", "#s-cal")
            snap(page, "10-buybacks", "#s-buyback")
            snap(page, "11-pension", "#s-pension")
            snap(page, "12-index-expiry", "#s-options")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/systematic-flows.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("ready") == "1" and y.get("hm"))
            check(y.get("board0") == "SPX", "phone: S&P 500 first")
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "13-phone-lead", "#sf-status", quality=55)
            snap(page, "14-phone-cta", "#s-cta", quality=55)
            snap(page, "15-phone-cal", "#s-cal", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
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
        r.ok("systematic flows page works on the live site: %s/systematic-flows.html" % BASE)


if __name__ == "__main__":
    main()
