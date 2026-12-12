#!/usr/bin/env python3
"""ops 7630 - re-runnable: the economic surprise page on the live site, in a real browser, after one run of the engine
on its newest code (full country names).

Khalid, 2026-12-12: "Keep working on features and ideas from bloomberg or top platforms or your own to keep improving
my platform."

  0. the engine's deployed code is the repository's; one run by hand unless the document is newer than the code
  1. the site serves economic-surprise.html, jh-surprise.js and data/surprise-index.json
  2. desktop width: tiles, the US line since 2015 with the yield pane, the board with the United States and the world
     first and every economy named, families, movers, recent releases; the economy buttons, spans and filters redraw;
     pointing at the chart shows a week; nothing off the side; no script error
  3. a phone's width: nothing off the side
  4. the economic calendar links to the page

Screenshots are kept in the report (SHOT blocks).
"""
from pathlib import Path
import base64
import gzip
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
NAME = "ops_7630_surprise_live_proof"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-surprise-index"
FILES = ("lambda_function.py", "si_core.py")
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const n = s => document.querySelectorAll(s).length;
  const codes = [...document.querySelectorAll('#si-board [data-si-country]')].map(b => b.getAttribute('data-si-country'));
  const names = [...document.querySelectorAll('#si-board [data-si-country]')].map(b => b.textContent);
  const yrs = [...document.querySelectorAll('#si-chart svg text')].map(x => x.textContent).filter(x => /^\\d{4}$/.test(x));
  return { status: (document.getElementById('si-status') || {}).innerText, tiles: n('#si-tiles > *'), chart: n('#si-chart svg'),
    yieldPane: /10-year Treasury yield/.test((document.getElementById('si-chart') || {}).innerHTML || ''), years: yrs.slice(0, 1).concat(yrs.slice(-1)),
    board: n('#si-board tbody tr'), codes: codes.slice(0, 4), shortNames: names.filter(x => /^[A-Z]{2}$/.test(x)),
    fam: n('#si-families tbody tr'), movers: n('#si-movers tbody tr'), recent: n('#si-recent tbody tr'), count: (document.getElementById('si-recent-count') || {}).innerText,
    title: (document.getElementById('si-chart-title') || {}).innerText, test: (document.getElementById('si-test') || {}).innerText,
    nan: /NaN|undefined|\\[object Object\\]/.test((document.getElementById('si-host') || {}).innerHTML || ''),
    tiles_text: [...document.querySelectorAll('#si-tiles > *')].map(t => t.innerText.replace(/\\s+/g, ' ').slice(0, 220)),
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
    from botocore.config import Config
    from ops_report import report
    A = load("ops_6846")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7630 - the economic surprise page, live, in a real browser")
        r.section("0. the engine on its newest code")
        differ, cfg = list(FILES), {}
        for _ in range(30):
            info = lam.get_function(FunctionName=FN)
            with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                z = zipfile.ZipFile(io.BytesIO(resp.read()))
            differ = [n for n in FILES if z.read(n) != (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes()]
            cfg = info["Configuration"]
            if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                break
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's (%s)" % str(cfg.get("LastModified"))[:19]):
            sys.exit(1)
        raw = s3.get_object(Bucket=BUCKET, Key="data/surprise-index.json")["Body"].read()
        doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        if str(doc.get("generated", ""))[:19] < str(cfg.get("LastModified", ""))[:19]:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = json.loads(resp["Payload"].read() or b"{}")
            if not check(not resp.get("FunctionError"), "one run in %.0f s: %s" % (time.time() - t0, json.dumps(body.get("head") or body)[:600])):
                sys.exit(1)
        else:
            r.log("the document (%s) is newer than the code: not run again" % doc.get("generated"))

        r.section("1. the site serves the page, its module and the document")
        ok = False
        for _ in range(45):
            try:
                page_html = fetch(BASE + "/economic-surprise.html?t=%d" % (time.time() * 1000))
                mod = fetch(BASE + "/jh-surprise.js?t=%d" % (time.time() * 1000))
                live = json.loads(fetch(BASE + "/data/surprise-index.json?t=%d" % (time.time() * 1000)))
                if "JHSurprise.mount" in page_html and "JHSurprise" in mod and (live.get("names") or {}).get("HU") == "Hungary":
                    ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(ok, "the site serves economic-surprise.html, jh-surprise.js and a document with every economy named"):
            sys.exit(1)
        r.kv(as_of=live["head"].get("as_of"), us=live["head"].get("us_growth"), world=live["head"].get("world_growth"), generated=live.get("generated"))
        r.log("test: %s" % json.dumps(live.get("test")))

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

            def settle(page):
                x = look(page)
                for _ in range(60):
                    if x.get("chart") and x.get("board"):
                        return x
                    page.wait_for_timeout(700)
                    x = look(page)
                return x

            r.section("2. desktop width")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/economic-surprise.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            x = settle(page)
            r.log("status: %s" % x.get("status"))
            for t in x.get("tiles_text") or []:
                r.log("   tile: " + t)
            r.log("rows: board %s, families %s, movers %s, recent %s (%s); chart years %s; first %s" % (x.get("board"), x.get("fam"), x.get("movers"), x.get("recent"), x.get("count"), x.get("years"), x.get("codes")))
            check(x.get("tiles", 0) >= 5, "%s tiles" % x.get("tiles"))
            check(x.get("chart") == 1 and x.get("yieldPane"), "the US line is drawn with the 10-year yield pane")
            check((x.get("years") or ["9999"])[0] <= "2016", "the line starts in %s" % (x.get("years") or ["?"])[0])
            check((x.get("codes") or [])[:2] == ["US", "WORLD"], "the United States first, the world second (%s)" % x.get("codes"))
            check(not x.get("shortNames"), "every economy on the board has its name (%s)" % x.get("shortNames"))
            check(x.get("board", 0) >= 30 and x.get("fam", 0) >= 4 and x.get("movers", 0) >= 4 and x.get("recent", 0) >= 50, "board, families, movers and recent releases filled")
            check(not x.get("nan"), "no broken values on the page")
            check(x.get("wide", 1) <= 0, "nothing off the side (%s px)" % x.get("wide"))
            shots["1-top"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-line').scrollIntoView({ block: 'start' })")
            box = page.evaluate("() => { const b = document.querySelector('#si-chart svg').getBoundingClientRect(); return [b.x, b.y, b.width, b.height]; }")
            page.mouse.move(box[0] + box[2] * 0.6, box[1] + box[3] * 0.3)
            page.wait_for_timeout(300)
            tip = page.evaluate("() => (document.getElementById('si-tip') || {}).innerText")
            check(bool(tip and re.search(r"\d{4}", tip)), "pointing at the chart shows a week: %s" % (tip or "")[:200])
            shots["2-chart"] = page.screenshot(type="jpeg", quality=60)
            seen = []
            for sel in ('[data-si-pick="CN"]', '[data-si-span="2024-12-01"]', '[data-si-pick="EU"]', '[data-si-infl]', '[data-si-pick="US"]', '[data-si-span="0000"]'):
                page.click(sel)
                page.wait_for_timeout(400)
                y = look(page)
                seen.append((sel, y.get("chart"), y.get("title"), y.get("yieldPane")))
            r.log("buttons: %s" % seen)
            check(all(s[1] == 1 for s in seen) and "CHINA" in (seen[0][2] or "").upper() and not seen[0][3] and seen[-1][3], "economy buttons and spans redraw; only the US carries the yield pane")
            page.click('[data-si-movers="world"]')
            page.click('[data-si-kind="inflation"]')
            page.select_option('#si-f-country', 'US')
            page.wait_for_timeout(400)
            y = look(page)
            check(y.get("recent", 0) >= 1 and "releases" in (y.get("count") or ""), "filters: US prices only shows %s" % y.get("count"))
            page.evaluate("() => document.getElementById('s-board').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["3-board"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-parts').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["4-parts-movers"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-recent').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["5-recent"] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => document.getElementById('s-test').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(300)
            shots["6-test"] = page.screenshot(type="jpeg", quality=60)
            check(not errs, "no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/economic-surprise.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(2500)
            y = settle(page)
            check(y.get("chart") == 1 and y.get("wide", 1) <= 0, "on a phone the page draws and nothing runs off the side (%s px)" % y.get("wide"))
            shots["7-phone"] = page.screenshot(type="jpeg", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()

            r.section("4. the economic calendar links here")
            cal = fetch(BASE + "/econ-calendar.html?t=%d" % (time.time() * 1000))
            check('href="/economic-surprise.html"' in cal, "econ-calendar.html links to the surprise page")
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("the economic surprise page works live")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
