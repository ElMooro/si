"""ops 7034 - read-only: the Global Markets desk on the live site, in a real browser. Re-runnable.
Nothing is written, nothing is invoked.

  1. what the site serves: the page, its script, the desk's document
  2. the page: status, map, tiles, boards, the table - against the document in the bucket
  3. the map's four layers: stocks, bonds, sovereign CDS, sovereign CISS
  4. a country's sheet, opened by a click on the map: its figures, its companies, what was behind its move
  5. the table: find a country, sort both ways
  6. chart.html: the Global markets button, and the desk opened inside the chart by a real click
  7. on a phone
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import os
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7034_global_markets_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MINUS = "−"
SEVEN = ["\u00a7%d" % i for i in range(1, 8)]      # the seven sections, numbered in reading order on every screen
REHEARSAL = os.environ.get("GM_PROOF_REHEARSAL")      # a local copy of the site: no chart page, no bucket
if REHEARSAL:
    BASE = REHEARSAL
PAGE = """() => {
  const q = (s) => document.querySelector(s), all = (s) => [...document.querySelectorAll(s)];
  const host = q('#gm-host');
  return {
    ready: host && host.dataset.ready, status: (q('#gm-status') || {}).innerText || '', title: (q('#gm-map-title') || {}).innerText || '',
    lands: all('#gm-map .gm-land').length, hatched: all('#gm-map .gm-land').filter(e => /gm-hatch/.test(e.getAttribute('fill') || '')).length,
    labels: all('#gm-map .gm-map-lbl').length, tiles: all('.gm-tile').length, cards: all('.gm-card').length, rows: all('#gm-table-body tbody tr').length,
    legend: all('#gm-legend span').map(e => e.innerText.trim()), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    badges: all('.jh-secbadge').map(e => (e.closest('[data-jh-chrome]') || e.classList.contains('float') ? 'INSIDE ' : '') + (e.innerText || '').trim()),
    check: (q('#gm-check') || {}).innerText || '', sheet: (q('#gm-sheet h3') || {}).innerText || null
  };
}"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def number(text):
    m = re.search(r"([+−-]?)\s*([\d,]+(?:\.\d+)?)", str(text or ""))
    if not m:
        return None
    v = float(m.group(2).replace(",", ""))
    return -v if m.group(1) in ("-", MINUS) else v


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text, width=1400):
            r.log(str(text)[:width])

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7034 - Global Markets on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        doc = json.loads(s3.get_object(Bucket=LIVE, Key="data/global-markets-desk.json")["Body"].read())
        rows = doc["countries"]
        by = {c["iso3"]: c for c in rows}
        cov = doc["coverage"]
        say("the document in the bucket: %s %s, generated %s, as of %s, coverage %s" % (doc["schema"], doc["version"], doc["generated_at"], doc["as_of"]["stocks"], cov))

        r.section("1. What the site serves")
        html, chart, waited = "", "", 0
        for _ in range(48):                     # the pages build takes minutes to reach the edge: wait for it, up to twelve minutes
            try:
                html = fetch(BASE + "/global-markets.html?t=%d" % (time.time() * 1000))
                chart = "&gm=20261129&" if REHEARSAL else fetch(BASE + "/chart.html?t=%d" % (time.time() * 1000))
            except Exception as exc:            # noqa: BLE001
                say("not served yet (%s)" % str(exc)[:100])
            if 'id="gm-host"' in html and ".gm-x{" in html and "data-jh-axis" in html and '"s-glance":"1"' in html and "&gm=20261129&" in chart:      # the page as it stands since the phone fixes
                named = re.findall(r'<script[^>]*src="(/jh-global-markets\.js[^"]*)"', html)
                if REHEARSAL or (named and "function bundSpread" in fetch(BASE + named[0])):      # and its script since the Bund spread is worked out on the page
                    break
            time.sleep(15)
            waited += 15
        src = re.findall(r'<script[^>]*src="(/jh-global-markets\.js[^"]*)"', html)
        check('id="gm-host"' in html and len(src) == 1 and "&gm=20261129&" in chart, "the page is served (after %d s) and names its script at %s; chart.html carries the new cache tag" % (waited, src))
        script = fetch(BASE + src[0]) if src else ""
        check("jh-reskin-skip" in script and "JHGlobalMarkets" in script and "#089981" in script and "#f23645" in script, "the script as served kept its data colours (%d bytes): the site build did not recolour it" % len(script))
        served = json.loads(fetch(BASE + "/data/global-markets-desk.json?t=%d" % (time.time() * 1000)))
        jp_doc = json.loads(fetch(BASE + "/data/global-markets/JPN.json?t=%d" % (time.time() * 1000)))
        check(served.get("generated_at") == doc["generated_at"] and jp_doc.get("schema") == "global-markets-country.v1", "the site hands out the desk's document of %s and Japan's own document" % served.get("generated_at"))

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))

            r.section("2. The page")
            page.goto(BASE + "/global-markets.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#gm-host[data-ready='1']", timeout=60000)
            page.wait_for_timeout(1200)
            g = page.evaluate(PAGE)
            say("script as loaded: %s" % page.evaluate("() => [...document.scripts].map(s => s.src).filter(s => /jh-global-markets/.test(s))"))
            say("status: %s" % g["status"])
            n_1w = sum(1 for c in rows if c.get("stock") and isinstance((c["stock"].get("usd") or {}).get("1W"), (int, float)))
            m = re.search(r"(\d+) countries coloured", g["title"])
            check(g["ready"] == "1" and ("%d stock markets" % cov["with_stocks"]) in g["status"] and ("%d sovereign CDS" % cov["with_cds"]) in g["status"], "the status line carries the document's own counts")
            check(g["lands"] >= 170 and m and int(m.group(1)) == n_1w and g["labels"] >= 15, "the map: %d outlines and dots, \"%s\" (the document holds %d with a one-week move), %d labels, legend %s" % (
                g["lands"], g["title"][:90], n_1w, g["labels"], g["legend"]))
            n_cards = len(doc["lists"]["booming"]) + len(doc["lists"]["dumping"])
            check(g["tiles"] >= 6 and g["cards"] == n_cards and g["rows"] == len(rows), "%d tiles; %d booming and dumping cards (the document lists %d); %d table rows for %d countries" % (g["tiles"], g["cards"], n_cards, g["rows"], len(rows)))
            cells = page.evaluate("""(isos) => Object.fromEntries(isos.map(i => { const tr = document.querySelector("#gm-table-body tr[data-iso='" + i + "']"); return [i, tr ? [...tr.children].map(td => td.innerText.trim()) : null]; }))""",
                                  ["JPN", "USA", "DEU", "BRA", "KOR", "IND"])
            heads = page.evaluate("() => [...document.querySelectorAll('#gm-table-body thead th')].map(th => th.innerText.replace(/[\\u25BE\\u25B4]/g, '').trim())")
            ok, shown = True, []
            for iso, tds in cells.items():
                c = by[iso]
                for col, want in (("1W", c["stock"]["usd"].get("1W")), ("1M", c["stock"]["usd"].get("1M")), ("YTD", c["stock"]["usd"].get("YTD")), ("10Y YIELD", (c.get("bond") or {}).get("y10")), ("CDS", (c.get("cds") or {}).get("bp"))):
                    i = next((k for k, h in enumerate(heads) if h.upper() == col), None)
                    got = number(tds[i]) if (tds and i is not None) else None
                    if want is None:
                        continue
                    if got is None or abs(got - want) > (0.51 if col == "CDS" else 0.051):
                        ok = False
                    shown.append("%s %s %s/%s" % (iso, col, tds[i] if tds and i is not None else None, want))
            check(ok and len(shown) >= 24, "table cells equal the document: %s" % "; ".join(shown[:14]))
            check(g["wide"] <= 0 and errs == [] and g["badges"] == SEVEN,
                  "no sideways scroll (%d px), no script error %s, seven numbered sections and no stray badge: %s" % (g["wide"], errs[:2], g["badges"]))
            say("the page's own check: %s" % g["check"])
            page.evaluate("() => document.getElementById('s-map').scrollIntoView()")
            page.wait_for_timeout(500)
            shots["1-map"] = page.screenshot(type="jpeg", quality=62)

            r.section("3. The four layers")

            def coloured():
                t = page.evaluate("() => document.getElementById('gm-map-title').innerText")
                mm = re.search(r"(\d+) countries coloured", t)
                return (int(mm.group(1)) if mm else -1), t.split("·")[0].strip()
            for sel, want, what in (
                    ("[data-win='1M']", sum(1 for c in rows if c.get("stock") and isinstance((c["stock"].get("usd") or {}).get("1M"), (int, float))), "stocks, one month"),
                    ("[data-smode='state']", sum(1 for c in rows if c.get("stock") and c["stock"].get("state")), "stocks, boom to dump"),
                    ("[data-layer='bonds']", sum(1 for c in rows if isinstance(((c.get("bond") or {}).get("chg") or {}).get("1M"), (int, float))), "bonds, change over a month"),
                    ("[data-bmode='lvl']", sum(1 for c in rows if isinstance((c.get("bond") or {}).get("y10"), (int, float))), "bonds, yield level"),
                    ("[data-layer='cds']", sum(1 for c in rows if isinstance((c.get("cds") or {}).get("bp"), (int, float))), "sovereign CDS, level"),
                    ("[data-layer='ciss']", sum(1 for c in rows if (c.get("ciss") or {}).get("sov") and not c["ciss"]["sov"].get("ended")), "SovCISS"),
                    ("[data-imode='sys']", sum(1 for c in rows if (c.get("ciss") or {}).get("sys")), "CISS")):
                page.click("#gm-bar " + sel)
                page.wait_for_timeout(250)
                n, title = coloured()
                check(n == want and want > 0, "%s: the map colours %d countries, the document holds %d (\"%s\")" % (what, n, want, title))
                if sel == "[data-layer='ciss']":
                    hatched = page.evaluate(PAGE)["hatched"]
                    check(hatched >= 4, "the SovCISS series the ECB ended are hatched, not coloured: %d outlines" % hatched)
                    page.click("#gm-bar [data-view='europe']")
                    page.wait_for_timeout(300)
                    shots["2-sovciss-europe"] = page.screenshot(type="jpeg", quality=55)
                    page.click("#gm-bar [data-view='world']")
            page.click("#gm-bar [data-layer='bonds']")
            page.click("#gm-bar [data-bmode='chg']")
            page.wait_for_timeout(300)
            shots["3-bonds"] = page.screenshot(type="jpeg", quality=55)
            page.click("#gm-bar [data-layer='stocks']")
            page.click("#gm-bar [data-smode='move']")
            page.click("#gm-bar [data-win='1W']")
            page.wait_for_timeout(300)

            r.section("4. A country's sheet, from a click on the map")
            at = page.evaluate("""() => { const el = document.querySelector("#gm-map [data-iso='JPN']"), svg = el.ownerSVGElement, b = el.getBBox();
              let best = null;                                  // a point that is inside the shape itself, not just inside its box
              for (let i = 1; i < 20 && !best; i++) for (let j = 1; j < 20 && !best; j++) { const pt = svg.createSVGPoint(); pt.x = b.x + b.width * i / 20; pt.y = b.y + b.height * j / 20; if (el.isPointInFill(pt)) best = pt; }
              if (!best) return null; const s = best.matrixTransform(svg.getScreenCTM()); return [s.x, s.y]; }""")
            page.evaluate("() => document.getElementById('s-map').scrollIntoView()")
            page.wait_for_timeout(300)
            at = page.evaluate("""() => { const el = document.querySelector("#gm-map [data-iso='JPN']"), svg = el.ownerSVGElement, b = el.getBBox();
              for (let i = 1; i < 20; i++) for (let j = 1; j < 20; j++) { const pt = svg.createSVGPoint(); pt.x = b.x + b.width * i / 20; pt.y = b.y + b.height * j / 20;
                if (el.isPointInFill(pt)) { const s = pt.matrixTransform(svg.getScreenCTM()); if (s.y > 5 && s.y < innerHeight - 5) return [s.x, s.y]; } } return null; }""")
            if at:
                page.mouse.move(at[0], at[1])
                page.wait_for_timeout(300)
                tip = page.evaluate("() => { const t = document.getElementById('gm-tip'); return t && t.style.display !== 'none' ? t.innerText.replace(/\\n+/g, ' | ') : null; }")
                check(bool(tip) and tip.startswith("Japan"), "the pointer over Japan shows its card: %s" % (tip or "")[:260])
                page.mouse.click(at[0], at[1])
            else:
                check(False, "no point inside Japan's outline was on screen")
                page.evaluate("() => document.querySelector(\"#gm-map [data-iso='JPN']\").dispatchEvent(new MouseEvent('click', {bubbles: true}))")
            try:
                page.wait_for_selector("#gm-sheet .gm-chartbox", timeout=30000)
            except Exception as exc:            # noqa: BLE001
                say("the country's own document did not arrive: %s" % str(exc)[:120])
            page.wait_for_timeout(900)
            sh = page.evaluate("""() => { const s = document.getElementById('gm-sheet'), all = (q) => [...s.querySelectorAll(q)];
              return { name: (s.querySelector('h3') || {}).innerText, basis: (s.querySelector('.gm-basis') || {}).innerText, win: all('.gm-win tbody tr').map(tr => [...tr.children].map(td => td.innerText.trim())),
                stats: all('.gm-stats > div').map(d => d.innerText.replace(/\\n+/g, ' | ')), first: (s.querySelector('.gm-first') || {}).innerText, drivers: all('.gm-drv').map(d => d.innerText.replace(/\\n+/g, ' | ').slice(0, 150)),
                charts: all('.gm-chartbox').length, paths: all('.gm-chartbox svg path').filter(p => (p.getAttribute('d') || '').length > 200).length, co: all('.gm-co tbody tr').length,
                links: all('.gm-heads a').length, blank: all('.gm-heads a').filter(a => a.target === '_blank' && /noopener/.test(a.rel)).length, lead: all('.gm-ld').length, selOnMap: document.querySelectorAll('#gm-map .gm-land.sel').length }; }""")
            jp = by["JPN"]
            say("sheet: %s | %s" % (sh["name"], (sh["basis"] or "")[:200]))
            row0 = sh["win"][0] if sh["win"] else []
            got = [number(x) for x in row0[1:]]
            want = [jp["stock"]["usd"].get(w) for w in doc["windows"]]
            check(sh["name"] == "Japan" and len(got) == 7 and all(a is not None and b is not None and abs(a - b) <= 0.051 for a, b in zip(got, want)) and sh["selOnMap"] == 1,
                  "a real click on Japan opened its sheet; its dollar moves equal the document's: %s against %s" % (row0[1:], want))
            say("stats: %s" % sh["stats"])
            de_y, jp_y = by["DEU"]["bond"]["y10"], by["JPN"]["bond"]["y10"]
            want_bp = round((jp_y - de_y) * 100)
            tile = next((x for x in sh["stats"] if x.upper().startswith("RATING")), "")
            check(("%s%d bp against the Bund" % ("+" if want_bp > 0 else "\u2212" if want_bp < 0 else "", abs(want_bp))) in tile.replace(",", ""),
                  "against the Bund is worked out from the two yields the document holds (Japan %.3f%%, Germany %.3f%%: %+d bp): %s" % (jp_y, de_y, want_bp, tile))
            y = jp["why"]["1W"]
            check(sh["first"] == y["first"] and len(sh["drivers"]) == len(y["drivers"]), "what was behind its week, as the engine wrote it: \"%s\" then %d lines of evidence" % ((sh["first"] or "")[:200], len(sh["drivers"])))
            n_co = len(jp_doc["leaders"]["rows"])
            check(sh["charts"] >= 3 and sh["paths"] >= 3 and sh["co"] == min(12, n_co) and sh["lead"] >= 4 and sh["links"] == sh["blank"],
                  "its own document drew %d charts (%d lines), the first %d of %d companies, %d leaders; %d headline links, all opening a new tab" % (sh["charts"], sh["paths"], sh["co"], n_co, sh["lead"], sh["links"]))
            page.evaluate("() => document.getElementById('gm-sheet').scrollIntoView()")
            page.wait_for_timeout(400)
            shots["4-sheet"] = page.screenshot(type="jpeg", quality=58)
            page.click("#gm-sheet [data-all]")
            page.wait_for_timeout(300)
            page.click("#gm-sheet th[data-csort='r1W']")
            page.wait_for_timeout(300)
            co = page.evaluate("() => [...document.querySelectorAll('#gm-sheet .gm-co tbody tr')].map(tr => tr.children[5].innerText.trim())")
            vals = [number(x) for x in co if number(x) is not None]
            page.click("#gm-sheet th[data-csort='r1W']")
            page.wait_for_timeout(300)
            co2 = [number(x) for x in page.evaluate("() => [...document.querySelectorAll('#gm-sheet .gm-co tbody tr')].map(tr => tr.children[5].innerText.trim())") if number(x) is not None]
            check(len(co) == n_co and vals == sorted(vals, reverse=True) and co2 == sorted(co2), "the whole basket opens (%d companies) and sorts by its week both ways: %s ... then %s ..." % (len(co), vals[:3], co2[:3]))
            page.evaluate("() => { const c = document.querySelector('#gm-sheet .gm-chartbox'); c.scrollIntoView({block: 'center'}); }")
            page.wait_for_timeout(400)
            box = page.evaluate("() => { const r = document.querySelector('#gm-sheet .gm-chartbox svg').getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }")
            page.mouse.move(box[0] + box[2] * 0.6, box[1] + box[3] * 0.5)
            page.wait_for_timeout(300)
            read = page.evaluate("() => document.querySelector('#gm-sheet .gm-chartbox .gm-read em').innerText")
            check(bool(re.search(r"\d{4}: in dollars", read or "")), "the pointer on its chart reads a day: %s" % read)
            shots["5-chart-and-companies"] = page.screenshot(type="jpeg", quality=55)

            r.section("5. The table")
            page.fill("#gm-find", "bra")
            page.wait_for_timeout(300)
            found = page.evaluate("() => [...document.querySelectorAll('#gm-table-body tbody tr td:first-child')].map(td => td.innerText.trim())")
            check(0 < len(found) <= 4 and any(x.startswith("Brazil") for x in found), "typing \"bra\" leaves %s" % found)
            page.fill("#gm-find", "")
            page.wait_for_timeout(200)
            page.click("#gm-table-body th[data-sort='cds']")
            page.wait_for_timeout(300)
            top = page.evaluate("() => document.querySelector('#gm-table-body tbody tr').dataset.iso")
            page.click("#gm-table-body th[data-sort='cds']")
            page.wait_for_timeout(300)
            low = page.evaluate("() => document.querySelector('#gm-table-body tbody tr').dataset.iso")
            last = page.evaluate("() => { const t = [...document.querySelectorAll('#gm-table-body tbody tr')]; return t[t.length - 1].dataset.iso; }")
            with_cds = sorted([c for c in rows if isinstance((c.get("cds") or {}).get("bp"), (int, float))], key=lambda c: c["cds"]["bp"])
            check(by[top]["cds"]["bp"] == with_cds[-1]["cds"]["bp"] and by[low]["cds"]["bp"] == with_cds[0]["cds"]["bp"] and not by[last].get("cds"),
                  "sorted by CDS: widest first %s (%s bp), turned over %s (%s bp) first, a country with no CDS (%s) last either way" % (by[top]["name"], by[top]["cds"]["bp"], by[low]["name"], by[low]["cds"]["bp"], by[last]["name"]))
            check(errs == [], "no script error through all of it: %s" % errs[:3])
            page.evaluate("() => document.getElementById('gm-board').scrollIntoView()")
            page.wait_for_timeout(400)
            shots["6-booming-and-dumping"] = page.screenshot(type="jpeg", quality=55)
            ctx.close()

            r.section("6. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            page.goto(BASE + "/global-markets.html?c=BRA&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#gm-host[data-ready='1']", timeout=60000)
            page.wait_for_timeout(2500)
            ph = page.evaluate(PAGE)
            mapw = page.evaluate("() => document.querySelector('#gm-map svg').getBoundingClientRect().width")
            check(ph["wide"] <= 0 and mapw > 300 and ph["sheet"] == "Brazil" and perrs == [] and ph["badges"] == SEVEN,
                  "390 px wide: the page is %d px wider than the screen, the map %d px, the link ?c=BRA opened %s, errors %s, sections %s" % (ph["wide"], mapw, ph["sheet"], perrs[:2], ph["badges"]))
            wide_tables = page.evaluate("""() => Array.from(document.querySelectorAll('#gm-sheet table')).map(t => { const x = t.closest('.gm-x'); return x ? [t.scrollWidth, x.clientWidth, getComputedStyle(x).overflowX] : null; })""")
            check(bool(wide_tables) and all(w and w[2] == "auto" for w in wide_tables) and any(w[0] > w[1] for w in wide_tables),
                  "every table on the sheet sits in its own scroll box (%d tables; the widest is %d px in a %d px box)" % (len(wide_tables), max(w[0] for w in wide_tables if w), max(w[1] for w in wide_tables if w)))
            page.evaluate("() => document.getElementById('gm-sheet').scrollIntoView()")
            page.wait_for_timeout(400)
            shots["9a-phone-sheet"] = page.screenshot(type="jpeg", quality=50)
            page.evaluate("() => document.getElementById('s-map').scrollIntoView()")
            page.wait_for_timeout(400)
            shots["9-phone"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()
            r.section("7. chart.html: the Global markets button")
            if REHEARSAL:
                raise SystemExit("rehearsal: sections 1-6 done, %d failed%s" % (len(fails), "".join("\n   " + f for f in fails)))
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-gm", timeout=45000, state="attached")
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate("() => { const all = [...document.querySelectorAll('button.wsdesk')]; const b = document.getElementById('btn-gm'); return { ids: all.map(x => x.id), label: b.querySelector('.l').textContent, title: b.title }; }")
            ids = bar["ids"]
            at = ids.index("btn-gm")
            check(bar["label"] == "Global markets" and bar["title"].startswith("Global markets") and ids[at - 1] == "btn-cot" and ids[at + 11] == "btn-auc" and len(ids) == len(set(ids)) == 58
                  and ids.index("btn-ldr") == ids.index("btn-13f") + 1, "the bar has one Global markets button, right after COT (%d desk buttons, none twice; 13F and Leaders still neighbours): \"%s\"" % (len(ids), bar["title"]))
            page.mouse.move(700, 3)                 # the toolbar hides until the pointer reaches the top edge
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(400)
            page.evaluate("() => document.getElementById('btn-gm').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(300)
            box = page.evaluate("() => { const q = document.getElementById('btn-gm').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            shots["7-chart-bar"] = page.screenshot(type="jpeg", quality=85, clip={"x": max(0, min(box[0] - 420, 700)), "y": max(0, box[1] - 14), "width": 900, "height": box[3] + 30})
            try:
                page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                page.click("#btn-gm", timeout=6000)
                how = "a real click at %s" % [round(x) for x in box[:2]]
            except Exception as exc:            # noqa: BLE001
                how = None
                say("the pointer could not click it (%s)" % str(exc)[:120])
            check(bool(how), "the pointer reaches the button and clicks it (%s)" % how)
            if not how:
                page.evaluate("() => document.getElementById('btn-gm').click()")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src2 = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            n_land, f_status = 0, ""
            try:
                inner = page.frame_locator("#ws-overlay iframe")
                inner.locator("#gm-host[data-ready='1']").wait_for(timeout=60000)
                inner.locator("#gm-map .gm-land.has").first.wait_for(timeout=30000)
                page.wait_for_timeout(900)
                n_land = inner.locator("#gm-map .gm-land.has").count()
                f_status = inner.locator("#gm-status").inner_text()
            except Exception as exc:            # noqa: BLE001
                say("the desk inside the chart was not read: %s" % str(exc)[:160])
            check("global-markets.html" in (src2 or "") and n_land >= 50 and ("%d stock markets" % cov["with_stocks"]) in f_status, "the click opens the desk inside the chart: %s, %d countries on its map, the same status line" % (src2, n_land))
            page.wait_for_timeout(600)
            shots["8-desk-in-chart"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()

            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), as_of=doc["as_of"]["stocks"], markets=cov["with_stocks"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the map, the four layers, the country sheet, the table and the chart button work on the site as built")


if __name__ == "__main__":
    main()
