#!/usr/bin/env python3
"""ops 7458 - read only, re-runnable: the WSTS world chip sales page on the live site, in a real browser.

Khalid, 2026-12-11: "Go ahead and implement the wsts now that we received a reply and check if it works"

  1. the site serves wsts-chip-sales.html, its script and the chart engine with the World chips button
  2. wsts-chip-sales.html: the tiles against the bank's document, the chip cycle reading with its three inputs, the three
     charts (each span), the up and down runs, the regions, the monthly figures ("Open the whole history"), the sources;
     WSTS named and linked under every figure block, every link to WSTS goes to wsts.org; no AI panel on the page;
     nothing off the side; a phone's width
  3. chart.html: the World chips button sits right after Taiwan sales and opens the page in the chart's workspace
  4. no script error anywhere

Screenshots are kept in the report (SHOT blocks) to be LOOKED at. Nothing is written, nothing is invoked; the browser
only reads justhodl.ai (WSTS's own site is never opened from here).
"""
from pathlib import Path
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
NAME = "ops_7458_wsts_chip_sales_browser_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; };
  const n = s => document.querySelectorAll(s).length;
  const links = [...document.querySelectorAll('a[href]')].map(a => a.getAttribute('href'));
  return { status: t('ws-status'), tiles: [...document.querySelectorAll('#ws-tiles .ws-tile')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    cycle: (t('ws-cycle') || '').slice(0, 1400), cycleRows: n('#ws-cycle tbody tr'), verdict: ((document.querySelector('#ws-cycle .ws-verdict') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    world: n('#ws-world svg polyline, #ws-world svg path'), growth: n('#ws-growth svg polyline, #ws-growth svg path'), bands: n('#ws-growth .ws-band'), regions: n('#ws-regions svg polyline, #ws-regions svg path'),
    phases: n('#ws-phases tbody tr'), regionRows: n('#ws-regions-table tbody tr'), regionsText: (t('ws-regions-table') || '').slice(0, 700),
    figures: n('#ws-figures tbody tr'), figuresCount: t('ws-figures-count'), figure0: ((document.querySelector('#ws-figures tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    sources: (t('ws-sources') || '').slice(0, 1500), credits: n('.ws-credit'), creditText: ((document.querySelector('.ws-credit') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    wstsLinks: links.filter(h => /wsts/i.test(h)), aiScript: n('script[src*="jh-page-ai"]'), aiPanel: n('[id*="page-ai"], .jh-page-ai, [data-page-ai]'),
    spans: [...document.querySelectorAll('[data-ws-span]')].map(b => b.getAttribute('data-ws-span') + (b.getAttribute('aria-pressed') === 'true' ? '*' : '')),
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


def stranger(key):
    """What someone with no credentials gets for a key of the bucket: the HTTP status."""
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7458 - the WSTS world chip sales page on the live site, in a real browser (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/wsts-chip-sales.json")["Body"].read())
        lat, cyc, chip = doc["latest"], doc["cycle"], doc["chip_cycle"]
        r.log("the bank's document: month %s, made %s; world %s bn (3MMA %s bn, %+.1f%% y/y); stage %s; chip cycle: %s"
              % (doc["month"], str(doc.get("generated_at"))[:19], lat["worldwide_bn"], lat["worldwide_3mma_bn"], lat["worldwide_3mma_yoy_pct"], cyc.get("stage"), chip.get("verdict")))

        r.section("0. the bank's first reading (ops 7457 ran it once at 20:26 UTC; its check counted 2 writes where the bank makes 3)")
        src = doc.get("source") or {}
        check(doc.get("schema") == "wsts-chip-sales.v1" and doc.get("ok") and not doc.get("stale"),
              "the reading: month %s, %s month(s) behind, %d months of record, %d problem(s)" % (doc["month"], doc.get("months_behind"), len(doc.get("rows") or []), len(doc.get("problems") or [])))
        check(str(src.get("page", "")).startswith("https://www.wsts.org/") and str(src.get("workbook", "")).startswith("https://www.wsts.org/") and "WSTS" in str(src.get("citation", "")),
              "WSTS is named and linked in the document: %s, published %s" % (src.get("publisher"), src.get("published")))
        check("online" in str(doc.get("ai_use", "")).lower(), "the document carries WSTS's no-online-AI condition")
        r.log("   latest: %s" % json.dumps({k: lat.get(k) for k in ("month", "worldwide_bn", "worldwide_yoy_pct", "worldwide_3mma_bn", "worldwide_3mma_yoy_pct", "worldwide_12m_bn", "worldwide_12m_yoy_pct", "ytd_bn", "ytd_yoy_pct")}))
        r.log("   regions: %s" % json.dumps(lat.get("regions"))[:700])
        r.log("   cycle: %s" % json.dumps({k: cyc.get(k) for k in ("growth_3mma_yoy_pct", "growth_3_months_ago_pct", "move_pp", "stage", "phase", "percentile_since_start")})[:700])
        r.log("   chip cycle: %s" % json.dumps({"verdict": chip.get("verdict"), "inputs": chip.get("inputs")})[:1200])
        kept = sorted(k["Key"] for k in s3.list_objects_v2(Bucket=BUCKET, Prefix="wsts-bank/").get("Contents", []))
        r.log("   kept by the bank: %s" % kept)
        originals = [k for k in kept if k.startswith("wsts-bank/original/")]
        check(originals and all(stranger(k) == 403 for k in originals), "the workbook as served is kept outside the published folder and a stranger is refused it (%d object(s))" % len(originals))
        r.log("   the bank's state (no figures: when it ran, the workbook's address, its month and a checksum) answers a stranger %s, like every bank's state" % stranger("wsts-bank/_state.json"))
        check(stranger("data/wsts-chip-sales.json") == 200, "a stranger can read the reading (figures with their source and link)")

        r.section("1. the site serves the page")
        page_ok = False
        for _ in range(40):
            try:
                html = fetch(BASE + "/wsts-chip-sales.html?t=%d" % (time.time() * 1000))
                m = re.search(r'src="(/jh-wsts-chip-sales\.js[^"]*)"', html)
                js = fetch(BASE + (m.group(1) if m else "/jh-wsts-chip-sales.js") + ("&" if m and "?" in m.group(1) else "?") + "t=%d" % (time.time() * 1000))
                eng = fetch(BASE + "/jh-chart-engine.js?t=%d" % (time.time() * 1000))
                if 'id="ws-host"' in html and "JHWstsChipSales" in js and "btn-wsts" in eng:
                    page_ok = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not check(page_ok, "the site serves wsts-chip-sales.html, its script, and the chart engine with the World chips button"):
            r.kv(status="RED")
            sys.exit(1)
        check(not re.search(r"<script[^>]+jh-page-ai", html), "the page loads no AI panel script (WSTS: no online AI)")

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

            def until(page, test, tries=40, step=500):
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

            r.section("2. the page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs, asked = [], []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.on("request", lambda q: asked.append(q.url) if "wsts" in q.url.lower() else None)
            page.goto("%s/wsts-chip-sales.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            x = until(page, lambda x: x.get("tiles") and x.get("figures") and x.get("cycleRows"))
            r.log("status: %s" % (x.get("status") or "")[:400])
            for t in x.get("tiles") or []:
                r.log("   tile: %s" % t)
            month_words = time.strftime("%B %Y", time.strptime(doc["month"], "%Y-%m"))
            check(len(x.get("tiles") or []) >= 5 and month_words in " ".join(x.get("tiles") or []) + (x.get("status") or ""),
                  "%d tiles; the page names the bank's month %s" % (len(x.get("tiles") or []), month_words))
            check(("%.1f" % lat["worldwide_3mma_bn"]) in " ".join(x.get("tiles") or []), "the 3-month average tile shows the bank's $%.1fbn" % lat["worldwide_3mma_bn"])
            r.log("cycle: %s" % x.get("cycle"))
            check(chip.get("verdict") and chip["verdict"][:40].lower() in (x.get("verdict") or "").lower(), "the chip cycle verdict reads as the bank's: %s" % x.get("verdict"))
            check(x.get("cycleRows") == 3, "the chip cycle lists its three inputs (WSTS, Korea, Taiwan): %s rows" % x.get("cycleRows"))
            check(x.get("world") and x.get("growth") and x.get("regions"), "three charts drawn: world %s, growth %s (%s downturn bands), regions %s lines" % (x.get("world"), x.get("growth"), x.get("bands"), x.get("regions")))
            check((x.get("phases") or 0) >= 10, "up and down runs: %s rows" % x.get("phases"))
            check(x.get("regionRows") == 5 or x.get("regionRows") == 4, "regions table: %s rows; %s" % (x.get("regionRows"), (x.get("regionsText") or "")[:300]))
            check(x.get("figures") and doc["month"][:4] in (x.get("figure0") or "") or month_words.split()[0][:3] in (x.get("figure0") or ""), "monthly figures, newest first: %s rows; %s; first %s" % (x.get("figures"), x.get("figuresCount"), (x.get("figure0") or "")[:160]))
            check((x.get("credits") or 0) >= 6 and "WSTS" in (x.get("creditText") or ""), "WSTS is credited under every figure block: %s credit lines; %s" % (x.get("credits"), (x.get("creditText") or "")[:200]))
            bad = [h for h in x.get("wstsLinks") or [] if not (h.startswith("https://www.wsts.org/") or h.startswith("/wsts-chip-sales") or h.startswith("#"))]
            check(len(x.get("wstsLinks") or []) >= 6 and not bad, "%d links to WSTS, all on wsts.org%s" % (len(x.get("wstsLinks") or []), ("; off: %s" % bad[:3]) if bad else ""))
            check("online" in (x.get("sources") or "").lower() and "WSTS" in (x.get("sources") or ""), "the sources section carries WSTS's terms and the no-online-AI note")
            check(not x.get("aiScript") and not x.get("aiPanel"), "no AI panel on the page")
            check(x.get("wide", 1) <= 0 and not x.get("gate"), "nothing off the side (%s px), no sign-in gate" % x.get("wide"))
            snap(page, "1-top")
            snap(page, "2-cycle", "#s-cycle")
            snap(page, "3-charts", "#s-charts")
            seen = []
            for sp in ("5", "all", "10"):
                page.click('[data-ws-span="%s"]' % sp)
                page.wait_for_timeout(500)
                y = look(page)
                seen.append((sp, y.get("world"), y.get("spans")))
            check(all(w for _, w, _ in seen), "each span redraws the charts: %s" % seen)
            snap(page, "4-phases", "#s-phases")
            snap(page, "5-regions", "#s-regions")
            before = look(page).get("figures")
            page.click("#ws-figures-open")
            y = until(page, lambda y: (y.get("figures") or 0) > (before or 0), tries=10)
            check((y.get("figures") or 0) >= len(doc["rows"]) - 1, "Open the whole history: %s rows of %s months" % (y.get("figures"), len(doc["rows"])))
            snap(page, "6-figures", "#s-figures")
            snap(page, "7-sources", "#s-sources")
            check(not [u for u in asked if "justhodl" not in u], "the page itself asks nothing of wsts.org (%s)" % [u[:80] for u in asked if "justhodl" not in u][:3])
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. the chart's World chips button")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/chart.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if page.evaluate("() => !!document.getElementById('btn-wsts')"):
                    break
                page.wait_for_timeout(500)
            order = page.evaluate("() => [...document.querySelectorAll('.wsico.wsdesk')].map(b => b.id)")
            check("btn-wsts" in order and order.index("btn-wsts") == order.index("btn-twn") + 1, "the World chips button sits right after Taiwan sales (%d desk buttons)" % len(order))
            page.wait_for_timeout(2500)
            page.evaluate("() => { const b = document.getElementById('btn-wsts'); b.scrollIntoView({ block: 'center' }); b.click(); }")
            page.wait_for_timeout(1500)
            src = page.evaluate("() => { const f = document.querySelector('#ws-overlay iframe'); return f ? f.getAttribute('src') : null; }")
            check(src and "wsts-chip-sales.html" in src, "the button opens the page in the chart's workspace (%s)" % src)
            frame = next((f for f in page.frames if "wsts-chip-sales" in (f.url or "")), None)
            inside = None
            if frame:
                for _ in range(40):
                    try:
                        inside = frame.evaluate("() => ({ tiles: document.querySelectorAll('#ws-tiles .ws-tile').length, credits: document.querySelectorAll('.ws-credit').length })")
                    except Exception:  # noqa: BLE001
                        inside = None
                    if inside and inside.get("tiles"):
                        break
                    page.wait_for_timeout(500)
            check(inside and inside.get("tiles") and inside.get("credits"), "inside the chart the page draws with its WSTS credit: %s" % inside)
            snap(page, "8-chart-workspace")
            check(not errs2, "no script error on the chart%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()

            r.section("4. a phone's width")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs3 = []
            page.on("pageerror", lambda e: errs3.append(str(e)[:180]))
            page.goto("%s/wsts-chip-sales.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            y = until(page, lambda y: y.get("tiles") and y.get("figures"))
            check(y.get("wide", 1) <= 0, "on a phone nothing runs off the side (%s px)" % y.get("wide"))
            snap(page, "9-phone", quality=55)
            check(not errs3, "no script error on the phone%s" % ((": " + "; ".join(errs3[:3])) if errs3 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), month=doc["month"], screenshots=len(shots))
        if not fails:
            r.ok("the WSTS world chip sales page works on the live site: %s/wsts-chip-sales.html" % BASE)


if __name__ == "__main__":
    main()
