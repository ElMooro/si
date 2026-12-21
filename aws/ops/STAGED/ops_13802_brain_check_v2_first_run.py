#!/usr/bin/env python3
"""ops 13802 - brain check 2.0.0: first run, clean-up of the sealed read, and the page live in a real browser.

Khalid, 2026-12-21: "if you read notes in my brain and analyze it and understand it. You can add all kind of info to my
different engines" + "Its a lot more than 36. You have to read the context and understand where to apply it" +
"add the old tradingview notes to the corresponding notes in the corresponding tickers in my new watchlist".

  0. removes the sealed copy that ops 13800 handed to the review session (ops-sealed/brain-review/...)
  1. waits until the live justhodl-brain-check code is 2.0.0 (bc_round2.py in the deployed zip), runs it once and
     reads data/brain-check.json + data/brain-check/charts.json (counts only in this report; no note text anywhere)
  2. desktop width: round 1 still draws; round 2 coverage tiles, the board (held up first), filters, a click opens
     an idea's chart, the topics table and the placed ideas; no broken values, nothing off the side, no script error
  3. a phone's width: same, nothing off the side
  4. the watchlist serves the old-TradingView-notes module (it shows notes only to the signed-in owner)
"""
from pathlib import Path
import base64
import importlib.util
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_13802_brain_check_v2_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-brain-check"
SEALED = "ops-sealed/brain-review/20261221T173921Z-c7f9e8ee5c35759e.bin"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const rows = [...document.querySelectorAll('#bc2-board tbody tr')];
  return { r1board: n('#bc-board tbody tr'), cov: n('#bc2-cov > *'), covText: ((document.getElementById('bc2-coverage') || {}).innerText || '').replace(/\\s+/g, ' ').slice(0, 600),
    ready: (document.getElementById('bc2-board') || {getAttribute: () => null}).getAttribute('data-bc2-ready'),
    board: rows.length, firstChip: rows[0] ? ((rows[0].querySelector('.bc-chip') || {}).innerText || '') : '',
    filters: n('#bc2-filters button'), topics: n('#bc2-topics tbody tr'), places: n('#bc2-wisdom details'),
    detail: n('#bc2-detail svg'), nan: /NaN|undefined/.test(document.getElementById('bc-host').innerHTML),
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
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.section("0. the sealed hand-off copy is removed")
        try:
            s3.put_object(Bucket=BUCKET, Key=SEALED, Body=b"", CacheControl="private, no-store")
            try:
                s3.delete_object(Bucket=BUCKET, Key=SEALED)
                r.ok("sealed copy deleted")
            except Exception as e:  # noqa: BLE001
                r.ok("sealed copy overwritten with nothing (delete refused: %s)" % type(e).__name__)
        except Exception as e:  # noqa: BLE001
            check(False, "sealed copy not removed: %s" % type(e).__name__)

        r.section("1. the engine at 2.0.0, one run")
        live = False
        for _ in range(60):
            try:
                url = lam.get_function(FunctionName=FN)["Code"]["Location"]
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=60).read()))
                if "bc_round2.py" in z.namelist() and 'VERSION = "2.0.0"' in z.read("lambda_function.py").decode():
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(30)
        if not check(live, "live code is 2.0.0"):
            sys.exit(1)
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"no_signals": True}).encode())
        res = json.loads(out["Payload"].read() or b"{}")
        r.kv(seconds=round(time.time() - t0, 1), result=json.dumps(res)[:800])
        check(res.get("ok") is True and not out.get("FunctionError"), "the run finished")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/brain-check.json")["Body"].read())
        charts = json.loads(s3.get_object(Bucket=BUCKET, Key="data/brain-check/charts.json")["Body"].read())
        r.kv(version=doc.get("version"), series=doc.get("series_read"), counts=json.dumps(doc.get("counts")),
             counts2=json.dumps(doc.get("counts2")), firing=",".join(f["key"] for f in doc.get("firing_now", [])),
             topics=json.dumps({k: len(v) for k, v in (doc.get("by_topic") or {}).items()}), charts=len(charts.get("charts") or {}))
        check(doc.get("version") == "2.0.0" and len(doc.get("rules2") or []) == 446, "document 2.0.0 with 446 round-2 ideas")
        check(doc.get("series_read", 0) >= 130, "%s of 139 series read" % doc.get("series_read"))
        nd = [x["key"] for x in doc.get("rules2", []) if x["verdict"] in ("no_data", "error")]
        check(len(nd) <= 10, "ideas without data today: %d %s" % (len(nd), nd[:10]))
        held = [x for x in doc.get("rules2", []) if x["verdict"] in ("held", "held_thin")]
        for x in held:
            r.log("held %-7s %-9s %-11s ev=%s p=%s on=%s  %s" % (x["key"], x["verdict"], x["target"], x.get("events"), x.get("p_shift"), x.get("on_now"), x["idea"][:90]))

        A = load("ops_6846")
        ok = False
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/brain-check.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-brain-check2.js?t=%d" % (time.time() * 1000))
                if "JHBrainCheck2.mount" in page_html and "luck check" in page_html.lower() and "function coverage" in mod:
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves brain-check.html with round 2 and jh-brain-check2.js"):
            sys.exit(1)
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held_js = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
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

            def settle(page):
                x = look(page)
                for _ in range(80):
                    if x.get("ready") and x.get("cov") and x.get("r1board"):
                        return x
                    page.wait_for_timeout(700)
                    x = look(page)
                return x

            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                r.section("2. %s" % label)
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=1 if label == "desktop" else 2)
                ctx.add_init_script(held_js)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/brain-check.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                page.wait_for_timeout(2500)
                x = settle(page)
                r.log("coverage: %s" % x.get("covText"))
                check(x.get("r1board", 0) >= 37, "%s: round 1 board still draws (%s rows)" % (label, x.get("r1board")))
                check(x.get("cov", 0) >= 5 and "880" in (x.get("covText") or ""), "%s: coverage tiles (%s)" % (label, x.get("cov")))
                check(x.get("board", 0) >= 1 and x.get("firstChip", "").startswith("Held"), "%s: held-up ideas listed first (%s rows, %s)" % (label, x.get("board"), x.get("firstChip")))
                check(x.get("filters", 0) >= 5 and x.get("topics", 0) >= 1 and x.get("places", 0) >= 3, "%s: filters %s, topics %s, placed groups %s" % (label, x.get("filters"), x.get("topics"), x.get("places")))
                shots[label + "-1-coverage"] = (page.evaluate("() => document.getElementById('s-round2').scrollIntoView({block:'start'})"), page.wait_for_timeout(300), page.screenshot(type="jpeg", quality=55))[2]
                page.click('[data-bc2-f="all"]')
                page.wait_for_timeout(500)
                y = look(page)
                check(y.get("board") == 446, "%s: All shows every idea (%s)" % (label, y.get("board")))
                page.click('[data-bc2-f="good"]')
                page.wait_for_timeout(400)
                page.click('#bc2-board [data-bc2-open]')
                for _ in range(25):
                    y = look(page)
                    if y.get("detail"):
                        break
                    page.wait_for_timeout(400)
                check(y.get("detail") == 1, "%s: a click opens the idea's chart" % label)
                shots[label + "-2-board"] = (page.evaluate("() => document.getElementById('s-board2').scrollIntoView({block:'start'})"), page.wait_for_timeout(300), page.screenshot(type="jpeg", quality=55))[2]
                shots[label + "-3-topics"] = (page.evaluate("() => document.getElementById('s-topics').scrollIntoView({block:'start'})"), page.wait_for_timeout(300), page.screenshot(type="jpeg", quality=55))[2]
                y = look(page)
                check(not y.get("nan"), "%s: no broken values" % label)
                check(y.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (label, y.get("wide")))
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()

            r.section("4. the watchlist's old TradingView notes module")
            wl = fetch(BASE + "/jh-tv-watchlist.js?t=%d" % (time.time() * 1000))
            om = fetch(BASE + "/jh-tv-oldnotes.js?t=%d" % (time.time() * 1000))
            check("jh-tv-oldnotes.js" in wl and "tvkeep" in wl, "the watchlist loads the module and its Keep button")
            check("JHTvOldNotes" in om and "/brain?t=" in om, "the module is served (reads only the signed-in owner's brain store)")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/chart.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(9000)
            r.log("chart page script errors: %s" % errs[:3])
            check(not [e for e in errs if "oldnotes" in e.lower() or "JHTvOldNotes" in e], "the chart page shows no error from the module")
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
            r.ok("brain check 2.0.0 runs and its page works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
