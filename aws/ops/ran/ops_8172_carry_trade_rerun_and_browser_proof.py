#!/usr/bin/env python3
"""ops 8172 - justhodl-carry-trade 1.1.0 rerun, then the live page in a real browser (desktop and a phone's width).

Khalid, 2026-12-16 04:51 UTC: "Creat an engine and a page and a heatmap that tracks carry trade world wide and also it
should track carry trade fueling liquidity into global markets or unwinding sucking liquidity outnof global markets. Pay
close attention to factors that lead to unwind of carry trade".

1.1.0: the unwind gauge is tested on a 6% carry fall within the next month (1.0.0's three-month test did no better than
chance after 2010), with the US-Japan 2-year gap and the S&P 500's 200-day trend as factors, and the euro rate carried on
by the ECB deposit rate after OECD's 3-month series stopped.

  1. waits for the deploy, runs the engine once without a graded signal (asynchronous invoke, polled in S3), logs the record
  2. desktop: the warning, tiles, heat map (every colouring), world map, factors, charts, years, regions, pairs, unwinds,
     record and the market test (S&P 500 first) are drawn; buttons redraw; nothing off the side; no script error
  3. a phone's width: nothing off the side; no script error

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
NAME = "ops_8172_carry_trade_rerun_and_browser_proof"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-carry-trade"
DOC = "data/carry-trade.json"
PUSHED = datetime(2026, 12, 16, 5, 40, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
  rows = sel => [...document.querySelectorAll(sel)].map(r => r.innerText.replace(/\\s+/g, ' ').trim());
  return { status: t('ct-status'), alarm: (t('ct-alarm') || '').slice(0, 2500), tiles: rows('#ct-tiles .ct-tile'), heatRows: n('#ct-heat tbody tr'),
    heat0: (rows('#ct-heat tbody tr')[0] || ''), heatText: (t('ct-heat') || '').slice(0, 400), mapLand: n('#ct-map path.has'), mapBoards: n('#ct-map .jwm-board'),
    strip: n('#ct-strip tbody tr'), charts: n('#s-history svg.ct-svg'), chartN: (document.querySelector('#ct-ch-yen svg') || {getAttribute: () => null}).getAttribute('data-n'),
    years: n('#ct-years tbody tr'), years0: (rows('#ct-years tbody tr').slice(-1)[0] || ''), years1: (rows('#ct-years tbody tr')[0] || ''),
    regions: n('#ct-regions tbody tr'), pairs: n('#ct-pairs tbody tr'), pairs0: (rows('#ct-pairs tbody tr')[0] || ''), episodes: n('#ct-episodes tbody tr'),
    record: rows('#ct-record .ct-tile'), lifts: n('#ct-lifts tbody tr'), markets0: (rows('#ct-markets tbody tr')[0] || ''), rules: (t('ct-rules') || '').length,
    hidden: [...document.querySelectorAll('#ct-host section[hidden]')].map(s => s.id),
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

        r.heading("ops 8172 - carry trade engine 1.1.0 rerun and the live page in a real browser")
        r.section("1. the engine")
        ready = False
        while time.time() - T0 < 30 * 60:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s" % cfg["LastModified"])
                ready = True
                break
            time.sleep(30)
        if not ready:
            r.fail("1.1.0 not deployed within 30 minutes")
            sys.exit(1)
        start = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"no_signal": true}')
        d = None
        while time.time() - start < 20 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > start:
                    d = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(start * 1000) - 5000)["events"][-40:]:
                msg = e["message"].strip()
                if msg and not msg.startswith(("START", "END")):
                    r.log("log: " + msg[:500])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        if not check(d is not None and d.get("version") == "1.1.0", "the engine wrote 1.1.0: %s" % (d or {}).get("version")):
            sys.exit(1)
        r.log("now: %s" % json.dumps(d["now"])[:900])
        t = d["test"]
        r.log("horizon %s days, threshold %s, weights %s" % (t["horizon_days"], t["threshold"], json.dumps(t["weights"])))
        for k in ("train", "test", "all"):
            r.log("%s: %s" % (k, json.dumps({x: t[k].get(x) for x in ("years", "base", "unwinds", "caught", "caught_pct", "caught_by_chance_pct", "warnings", "false_alarms", "fall_odds_when_on_pct", "fall_odds_any_day_pct", "lift", "on_share_pct", "median_lead_days", "missed_list")})))
        for x in d["triggers"]:
            r.log("%s rank %s weight %s train %s test %s (%s)" % (x["id"], x["rank"], x["weight"], (x["train"] or {}).get("lift"), (x["test"] or {}).get("lift"), x["text"]))
        r.log("euro rate: %s" % json.dumps(d["sources"]["rates"].get("EUR")))
        check(d["sources"]["rates"].get("EUR", {}).get("last", "") >= "2026-10-01", "the euro rate runs to %s" % d["sources"]["rates"].get("EUR", {}).get("last"))
        check(d["market_test"][0]["market"] == "S&P 500", "S&P 500 first in the market test")

        r.section("2. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/carry-trade.html?t=%d" % (time.time() * 1000))
                js = fetch(BASE + "/jh-carry-trade.js?t=%d" % (time.time() * 1000))
                if 'id="s-unwind"' in html and "a warning on as often at random" in js:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves carry-trade.html and the 1.1.0 page script"):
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

            def until(page, test, tries=50, step=500):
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
                page.wait_for_timeout(600)

            r.section("3. desktop")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/carry-trade.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("heatRows") and x.get("charts") == 4 and x.get("mapLand"))
            r.log("status: %s" % x.get("status"))
            r.log("alarm: %s" % x.get("alarm"))
            for q in x.get("tiles") or []:
                r.log("   tile: %s" % q[:300])
            bad = [q for q in [x.get("alarm") or ""] + (x.get("tiles") or []) + (x.get("record") or []) if "NaN" in q or "undefined" in q or "object Object" in q]
            check(not bad, "the warning, tiles and record read in words and numbers")
            check(("%d / 100" % int(d["now"]["gauge"])) in (x.get("alarm") or ""), "the warning shows the gauge %s" % d["now"]["gauge"])
            targets = len({p["target"] for p in d["pairs"]})
            check(x.get("heatRows") == targets and "USD" in (x.get("heat0") or ""), "heat map: %s rows (%s currencies), the dollar first: %s" % (x.get("heatRows"), targets, (x.get("heat0") or "")[:120]))
            check((x.get("mapLand") or 0) >= 15, "world map: %s countries coloured, %s boards" % (x.get("mapLand"), x.get("mapBoards")))
            check(x.get("strip") == len(d["triggers"]) + 1, "factor strip: %s rows" % x.get("strip"))
            check(x.get("charts") == 4 and int(x.get("chartN") or 0) > 1500, "4 history charts, %s weeks since 1995" % x.get("chartN"))
            check((x.get("years") or 0) >= 30 and (x.get("years0") or "").startswith("1995"), "years map: %s years, oldest %s" % (x.get("years"), (x.get("years0") or "")[:60]))
            check((x.get("regions") or 0) >= 5 and (x.get("pairs") or 0) >= 15 and (x.get("pairs0") or "").startswith("USD/JPY"), "regions %s rows, yen pairs %s rows, first %s" % (x.get("regions"), x.get("pairs"), (x.get("pairs0") or "")[:40]))
            check(x.get("episodes") == len(d["episodes"]) and len(x.get("record") or []) == 2 and (x.get("lifts") or 0) == len(d["triggers"]), "unwinds %s, record cards %s, factor lifts %s" % (x.get("episodes"), len(x.get("record") or []), x.get("lifts")))
            for q in x.get("record") or []:
                r.log("   record: %s" % q[:400])
            check((x.get("markets0") or "").startswith("S&P 500"), "market test, S&P 500 first: %s" % (x.get("markets0") or "")[:160])
            check(not x.get("hidden"), "every section shown (hidden: %s)" % x.get("hidden"))
            snap(page, "1-warning", "#ct-status")
            snap(page, "2-heat", "#s-heat")
            seen = {}
            for v in ("carry_vol", "r1m_pct", "r1y_pct", "state"):
                click(page, '[data-hv="%s"]' % v)
                y = look(page)
                seen[v] = y.get("heatText") != x.get("heatText")
            check(all(seen.values()), "every heat map colouring redraws: %s" % seen)
            snap(page, "3-heat-state", "#s-heat")
            snap(page, "4-map", "#s-map")
            snap(page, "5-factors", "#s-triggers")
            click(page, '[data-sp="5"]')
            y = look(page)
            check(y.get("chartN") != x.get("chartN"), "5 years redraws the charts (%s weeks)" % y.get("chartN"))
            snap(page, "6-history", "#s-history")
            click(page, '[data-yb="em"]')
            y = look(page)
            check(y.get("years1") != x.get("years1"), "the EM basket's years map: %s" % (y.get("years1") or "")[:120])
            snap(page, "7-years", "#s-years")
            click(page, '[data-pf="USD"]')
            y = look(page)
            check("/USD" in (y.get("pairs0") or ""), "dollar-funded pairs: %s" % (y.get("pairs0") or "")[:60])
            snap(page, "8-pairs", "#s-pairs")
            snap(page, "9-record", "#s-episodes")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/carry-trade.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("heatRows") and y.get("charts") == 4)
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "10-phone-warning", "#ct-status", quality=55)
            snap(page, "11-phone-heat", "#s-heat", quality=55)
            snap(page, "12-phone-map", "#s-map", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), gauge=d["now"]["gauge"], screenshots=len(shots))
        if fails:
            sys.exit(1)
        r.ok("carry trade page works on the live site: %s/carry-trade.html" % BASE)


if __name__ == "__main__":
    main()
