#!/usr/bin/env python3
"""ops 7567 (7566 with case-blind text checks, a 1x phone and overflow diagnostics) - re-runnable: the unemployment engine's fix is deployed and run, then the page on the live site, in a real browser.

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
database in my system and also hong kong, chile, peru, korea"

  0. justhodl-unemployment: the deployed code is the repository's (Kosovo as one row, the Channel Islands named); one
     run by hand when the reading predates that code; the published reading checked
  1. the site serves unemployment.html, its script, the US state outlines and the chart engine with the Unemployment button
  2. unemployment.html: the status, tiles, world map (each layer), every country (United States, then the aggregates, then
     lowest rate first), the state map (each layer) and table, every US measure, claims, Hong Kong, Chile, Peru and
     Korea, Europe, the charts (each span and each picker), method and sources; nothing off the side; no script error
  3. chart.html: the Unemployment button sits right after Industries and opens the page in the chart's workspace
  4. a phone's width

Screenshots are kept in the report (SHOT blocks). Only the engine is invoked (once, when needed); nothing else is written.
"""
from datetime import datetime, timezone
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
NAME = "ops_7567_unemployment_page_live_proof2"
BUCKET = "justhodl-dashboard-live"
FN, OUT = "justhodl-unemployment", "data/unemployment.json"
FILES = ("lambda_function.py", "ue_catalog.py", "ue_fetch.py", "ue_build.py", "iso3_names.json")
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const isos = [...document.querySelectorAll('#ue-world tbody tr[data-ue-iso]')].map(r => r.getAttribute('data-ue-iso'));
  const rates = [...document.querySelectorAll('#ue-world tbody tr[data-ue-iso]:not(.ic-pin):not(.ue-stale)')].map(r => parseFloat((r.children[2] || {}).innerText));
  const sts = [...document.querySelectorAll('#ue-states tbody tr[data-ue-st]')].map(r => parseFloat((r.children[2] || {}).innerText));
  return { status: t('ue-status'), tiles: [...document.querySelectorAll('#ue-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    mapPaths: n('#ue-map svg path'), mapText: (t('ue-map') || '').slice(0, 600), mapLayers: [...document.querySelectorAll('#ue-map button')].map(b => b.innerText.trim()).filter(Boolean).slice(0, 30),
    isos: isos, rates: rates, worldRows: isos.length, states: sts, statePaths: n('#ue-statemap svg path'), stateLabels: n('#ue-statemap svg text'),
    stLayers: [...document.querySelectorAll('[data-ue-stlayer]')].map(b => b.getAttribute('data-ue-stlayer') + (b.getAttribute('aria-pressed') === 'true' ? '*' : '')),
    usRows: n('#ue-us tbody tr'), usGroups: n('#ue-us h3'), claims: n('#ue-claims tbody tr'), focus: [...document.querySelectorAll('[data-ue-focus]')].map(e => e.getAttribute('data-ue-focus')),
    focusCharts: n('.ue-fchart svg polyline'), europe: n('#ue-europe tbody tr'),
    charts: Object.fromEntries(['us', 'sahm', 'claims', 'pick', 'state', 'country'].map(k => [k, n('#ue-chart-' + k + ' svg polyline')])),
    stateTitle: t('ue-chart-state-title'), countryTitle: t('ue-chart-country-title'), pickTitle: t('ue-chart-pick-title'),
    method: (t('ue-method') || '').slice(0, 300), sources: (t('ue-sources') || '').slice(0, 3000),
    spans: [...document.querySelectorAll('[data-mc-span]')].map(b => b.getAttribute('data-mc-span') + (b.getAttribute('aria-pressed') === 'true' ? '*' : '')),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    over: (() => { const W = document.documentElement.clientWidth, out = []; document.querySelectorAll('body *').forEach(e => { const r = e.getBoundingClientRect(); if (r.right > W + 1 && r.width > 0) { let p = e.parentElement, inside = false; while (p) { const o = getComputedStyle(p).overflowX; if (o === 'auto' || o === 'scroll' || o === 'hidden') { inside = true; break; } p = p.parentElement; } if (!inside) out.push((e.tagName + '#' + (e.id || '') + '.' + String(e.className && e.className.baseVal != null ? e.className.baseVal : e.className || '')).slice(0, 80) + ' r=' + Math.round(r.right)); } }); return out.slice(0, 12); })(), gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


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
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def unpacked(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7567 - unemployment: the engine's fix deployed and run, then the page on the live site")
        r.section("0. the engine")
        differ, modified = list(FILES), None
        for _ in range(24):
            try:
                info = lam.get_function(FunctionName=FN)
                with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:      # signed address: never logged
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                held = set(z.namelist())
                differ = [n for n in FILES if not (n in held and z.read(n) == (ROOT / "aws/lambdas" / FN / "source" / n).read_bytes())]
                cfg = info["Configuration"]
                if not differ and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    modified = datetime.fromisoformat(cfg["LastModified"].replace("+0000", "+00:00"))
                    r.log("code of %s" % str(cfg.get("LastModified"))[:19])
                    break
            except Exception as e:  # noqa: BLE001
                r.log("not yet: %s" % str(e)[:120])
            time.sleep(30)
        if not check(not differ, "deployed code is the repository's" if not differ else "deployed code differs: %s" % differ):
            raise SystemExit(1)
        doc = unpacked(OUT)
        built = datetime.fromisoformat(str(doc.get("generated_at")).replace("Z", "+00:00"))
        if modified and built < modified:
            t0 = time.time()
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = json.loads(resp["Payload"].read() or b"{}")
            r.log("ran in %.0f s: %s" % (time.time() - t0, json.dumps(body)[:500]))
            check(body.get("ok") is True, "the run answered ok")
            doc = unpacked(OUT)
        else:
            r.log("the reading (%s) already comes from this code" % str(doc.get("generated_at"))[:19])
        names = [w["name"] for w in doc["world"]]
        check(names.count("Kosovo") == 1, "Kosovo is one row (%d)" % names.count("Kosovo"))
        coded = [w["iso"] for w in doc["world"] if w["name"] == w["iso"] and w["iso"] not in ("G7", "OECD")]
        check(not coded, "every country has its name%s" % (": " + str(coded) if coded else ""))
        r.log("data month %s; counts %s" % (doc.get("data_month"), json.dumps(doc.get("counts"))))

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(45):
            try:
                html = fetch(BASE + "/unemployment.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-unemployment\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-unemployment.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                geo = fetch(BASE + "/assets/us-states.json?t=%d" % (time.time() * 1000))
                eng = fetch(BASE + "/jh-chart-engine.js?t=%d" % (time.time() * 1000))
                if 'id="ue-host"' in html and "jh-unemployment.js?v=20261212b" in html and "ws-scroll\"><table" in js and "JHUnemployment" in js and '"viewBox"' in geo and "btn-unemp" in eng:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves unemployment.html, its script, the state outlines and the chart engine with the Unemployment button"):
            raise SystemExit(1)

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
                    page.wait_for_timeout(500)
                try:
                    shots[name] = page.screenshot(type="jpeg", quality=quality)
                except Exception as e:  # noqa: BLE001
                    r.log("screenshot %s not taken: %s" % (name, str(e)[:120]))

            r.section("2. the page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/unemployment.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("worldRows") and x.get("statePaths") and x.get("mapPaths") and (x.get("charts") or {}).get("country") and x.get("focusCharts"))
            r.log("status: %s" % (x.get("status") or "")[:600])
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t[:220])
            check(len(x.get("tiles") or []) >= 10 and (x.get("tiles") or [""])[0].lower().startswith("united states"), "%d tiles, the United States first" % len(x.get("tiles") or []))
            check((x.get("mapPaths") or 0) >= 150, "the world map draws %s shapes; layers: %s" % (x.get("mapPaths"), x.get("mapLayers")))
            isos = x.get("isos") or []
            aggs = [i for i in isos[1:6] if i in ("EA", "EU", "OECD", "G7")]
            check(isos[:1] == ["USA"] and len(aggs) == 4, "every country: the United States, then the aggregates: %s" % isos[:6])
            rates = [v for v in x.get("rates") or [] if v == v]
            check(len(rates) >= 150 and rates == sorted(rates), "then %d countries lowest rate first (%s ... %s)" % (len(rates), rates[:3], rates[-2:]))
            sts = [v for v in x.get("states") or [] if v == v]
            check(len(sts) >= 51 and sts == sorted(sts), "%d states lowest rate first (%s ... %s)" % (len(sts), sts[:3], sts[-2:]))
            check((x.get("statePaths") or 0) == 51 and (x.get("stateLabels") or 0) >= 50, "the state map: %s shapes, %s labels" % (x.get("statePaths"), x.get("stateLabels")))
            check((x.get("usRows") or 0) >= 50 and (x.get("usGroups") or 0) >= 7, "every US measure: %s rows in %s groups; %s weekly claims rows" % (x.get("usRows"), x.get("usGroups"), x.get("claims")))
            check(x.get("focus") == ["HKG", "CHL", "PER", "KOR"] and (x.get("focusCharts") or 0) >= 4, "Hong Kong, Chile, Peru, Korea: %s (%s chart lines)" % (x.get("focus"), x.get("focusCharts")))
            check((x.get("europe") or 0) >= 25, "Europe: %s rows" % x.get("europe"))
            check(all((x.get("charts") or {}).get(k) for k in ("us", "sahm", "claims", "pick", "state", "country")), "charts drawn: %s" % x.get("charts"))
            check("Eurostat" in (x.get("sources") or "") and "does not cover" in (x.get("sources") or "").lower(), "sources: %s" % (x.get("sources") or "")[:400])
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate %s" % (x.get("wide"), x.get("over")))
            snap(page, "1-top")
            snap(page, "2-map", "#s-map")
            # each world map layer
            layers = page.evaluate("() => [...document.querySelectorAll('#ue-map [data-jl]')].map(b => b.getAttribute('data-jl'))")
            seen = []
            for k in layers[:4]:
                page.click('#ue-map [data-jl="%s"]' % k)
                page.wait_for_timeout(500)
                seen.append((k, page.evaluate("() => [...document.querySelectorAll('#ue-map svg path')].filter(p => (p.getAttribute('fill') || '').startsWith('#')).length")))
            r.log("world map layers: %s" % seen)
            if layers:
                page.click('#ue-map [data-jl="%s"]' % layers[0])
            snap(page, "3-world-table", "#s-world")
            stseen = []
            for k in ("chg", "gap", "claims", "rate"):
                page.click('[data-ue-stlayer="%s"]' % k)
                page.wait_for_timeout(400)
                y = look(page)
                stseen.append((k, y.get("statePaths"), y.get("stLayers")))
                if k == "gap":
                    snap(page, "4b-states-gap", "#s-states")
            check(all(n == 51 for _, n, _ in stseen), "each state layer redraws: %s" % [(k, n) for k, n, _ in stseen])
            snap(page, "4-states", "#s-states")
            snap(page, "5-us", "#s-us")
            snap(page, "6-focus", "#s-focus")
            snap(page, "7-europe", "#s-europe")
            spans = []
            for sp in ("5", "all", "10"):
                page.click('[data-mc-span="%s"]' % sp)
                page.wait_for_timeout(500)
                spans.append((sp, (look(page).get("charts") or {}).get("us")))
            check(all(v for _, v in spans), "each span redraws the charts: %s" % spans)
            page.select_option("#ue-pick-state", "CA")
            page.select_option("#ue-pick-country", "DEU")
            page.select_option("#ue-pick-us", "U6RATE")
            page.wait_for_timeout(700)
            y = look(page)
            check("california" in (y.get("stateTitle") or "").lower() and "germany" in (y.get("countryTitle") or "").lower() and (y.get("charts") or {}).get("state") and (y.get("charts") or {}).get("country"),
                  "pickers redraw: %s / %s / %s" % (y.get("stateTitle"), y.get("countryTitle"), y.get("pickTitle")))
            snap(page, "8-charts", "#s-charts")
            page.evaluate("() => { const b = document.querySelector('#ue-states [data-ue-state=\"TX\"]'); if (b) b.click(); }")
            page.wait_for_timeout(700)
            y = look(page)
            check("texas" in (y.get("stateTitle") or "").lower(), "clicking Texas in the table charts it: %s" % y.get("stateTitle"))
            snap(page, "9-sources", "#s-sources")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. the chart's Unemployment button")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if page.evaluate("() => !!document.getElementById('btn-unemp')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-unemp" in order and order.index("btn-unemp") == order.index("btn-indc") + 1, "the Unemployment button sits right after Industries (%d desk buttons)" % len(order))
            page.wait_for_timeout(2500)
            page.evaluate("() => { const b = document.getElementById('btn-unemp'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            page.wait_for_timeout(1500)
            src = page.evaluate("() => { const f = document.querySelector('#ws-overlay iframe'); return f ? f.getAttribute('src') : null; }")
            check(src and "unemployment.html" in src, "the button opens the page in the chart's workspace (%s)" % src)
            frame = next((f for f in page.frames if "unemployment" in (f.url or "")), None)
            inside = None
            if frame:
                for _ in range(40):
                    try:
                        inside = frame.evaluate("() => ({ rows: document.querySelectorAll('#ue-world tbody tr').length, first: (document.querySelector('#ue-world tbody tr') || { getAttribute: () => null }).getAttribute('data-ue-iso') })")
                    except Exception:  # noqa: BLE001
                        inside = None
                    if inside and inside.get("rows"):
                        break
                    page.wait_for_timeout(500)
            check(inside and inside.get("rows") and inside.get("first") == "USA", "inside the chart the page draws, the United States first: %s" % inside)
            snap(page, "10-chart-workspace")
            check(not errs2, "no script error on the chart%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=1)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/unemployment.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("worldRows") and y.get("statePaths"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px; tables scroll inside their boxes) %s" % (y.get("wide"), y.get("over")))
            snap(page, "11-phone", quality=55)
            snap(page, "12-phone-states", "#s-states", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), month=doc.get("data_month"), screenshots=len(shots))
        if not fails:
            r.ok("the unemployment page works on the live site: %s/unemployment.html" % BASE)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
