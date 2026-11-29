#!/usr/bin/env python3
"""ops 7042 - the Dollar desk's world map on the LIVE site, in a real browser.  READ-ONLY.

Khalid, 2026-11-29: "add the same [world map] to track how is every country worldwide doing against the dollar and gold
which one is pumping, which are dumping, which are holding steady, same for gold. this is should be under my dollar dxy
icon and engine".

Opens justhodl.ai as a visitor would and proves, against the engine's own document in the bucket:
  1. what the site serves;                     6. the three boards, each opening whole;
  2. the Dollar desk exactly as it was;        7. the table: whole, both ways, by country and by currency;
  3. the World map tab, by a real click;       8. back to his desk, and the choice kept;
  4. both layers, both ways of colouring;      9. a 390 px phone;
  5. a currency's sheet from a click on Japan; 10. chart.html: the Dollar button, then the map inside the chart.
Nothing is written, invoked or changed.  Re-runnable.  DM_PROOF_REHEARSAL=<local site> rehearses sections 1-9.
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
NAME = "ops_7042_dollar_map_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MINUS = "−"
CARDS, FAMILIES = 103, 9                 # the Dollar desk as Khalid has it since 2026-11-22: nine families, 103 series
REHEARSAL = os.environ.get("DM_PROOF_REHEARSAL")
if REHEARSAL:
    BASE = REHEARSAL
VIEW = """() => {
  const q = (s) => document.querySelector(s), all = (s) => [...document.querySelectorAll(s)];
  const v = q('#dw-view'), mb = q('#macro-body'), map = q('#dm-map');
  return {
    tabs: all('#dw-tabs .dw-tab').map(e => [e.getAttribute('data-dwview'), e.innerText.trim(), e.classList.contains('on')]), chips: (q('#dw-tabs .dw-chips') || {}).innerText || '',
    viewHidden: !v || v.hidden, macroShown: !!mb && getComputedStyle(mb).display !== 'none', cards: all('#macro-body .macro-item[data-symbol]').length, families: all('#macro-body .macro-cat').length,
    title: (q('#macro-modal-title') || {}).innerText || '', search: !!q('#macro-search-input') && getComputedStyle(q('#macro-search-input')).display !== 'none',
    status: (q('#dm-status') || {}).innerText || '', mapTitle: (q('#dm-map-title') || {}).innerText || '', coloured: map ? +map.getAttribute('data-coloured') : null,
    lands: all('#dm-map .dm-land').length, has: all('#dm-map .dm-land.has').length, labels: all('#dm-map .dm-map-lbl').length, hatched: all('#dm-map .dm-land').filter(e => /dm-hatch/.test(e.getAttribute('fill') || '')).length,
    tiles: all('#dm-glance .dm-tile').map(e => e.innerText.replace(/\\n/g, ' | ')), legend: all('#dm-legend span').map(e => e.innerText.trim()),
    boards: all('.dm-board').map(e => [e.getAttribute('data-board'), e.querySelectorAll('.dm-item').length, (e.querySelector('h3') || {}).innerText.replace(/\\n/g, ' ')]),
    rows: all('#dm-t tbody tr').length, count: (q('#dm-count') || {}).innerText || '', sheet: (q('#dm-sheet h3') || {}).innerText || null,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, check: (q('#dm-check') || {}).innerText || ''
  };
}"""
BRING = """(sel) => { const v = window.JHDollarMapView, e = document.querySelector(sel); if (v && e) v.bring(e, false); return !!(v && e); }"""
INSIDE = """(iso) => { const e = document.querySelector("#dm-map [data-iso='" + iso + "']"); if (!e) return null; window.JHDollarMapView.bring(document.getElementById('dm-h-map'), false); const r = e.getBoundingClientRect();
  for (let i = 1; i < 40; i++) for (let j = 1; j < 40; j++) { const x = r.left + r.width * i / 40, y = r.top + r.height * j / 40; if (document.elementFromPoint(x, y) === e) return [x, y]; } return null; }"""
FILLS = """() => { const J = window.JHDollarMap, out = {}; const want = {}; J.STATES.forEach(s => { want[J.fill({ t: J.STATE_TONE[s], kind: 'state', state: s }, 'rg')] = s; }); want[J.PALETTES.rg.none] = 'NONE';
  [...document.querySelectorAll('#dm-map .dm-land')].forEach(e => { const f = (e.getAttribute('fill') || '').toLowerCase(); const k = want[f] || (/dm-hatch/.test(f) ? 'BLANK' : 'OTHER ' + f); out[k] = (out[k] || 0) + 1; }); return out; }"""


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


def numbers(text):
    out = []
    for m in re.finditer(r"([+−-]?)([\d,]+(?:\.\d+)?)%", str(text or "")):
        v = float(m.group(2).replace(",", ""))
        out.append(-v if m.group(1) in ("-", MINUS) else v)
    return out


def shown(v):
    """a percentage as the page prints it: two decimals under ten, one above"""
    return round(v, 2 if abs(v) < 10 else 1)


def group(v):
    return "{:,.0f}".format(v)


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text, width=1500):
            r.log(str(text)[:width])

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7042 - the Dollar desk's world map on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        if REHEARSAL:
            doc = json.loads(fetch(BASE + "/data/dollar-desk.json"))
        else:
            import boto3
            doc = json.loads(boto3.client("s3", region_name=REGION).get_object(Bucket=LIVE, Key="data/dollar-desk.json")["Body"].read())
        by = {x["ccy"]: x for x in doc["currencies"]}
        cby = {c["iso3"]: c for c in doc["countries"]}
        c = doc["counts"]

        def row_of(country):
            return None if country.get("why_blank") else by.get(country["ccy"])
        say("the document in the bucket: %s %s, generated %s, as of %s; %d currencies, %d of %d countries" % (doc["schema"], doc["version"], doc["generated_at"], doc["as_of"], c["currencies"], c["countries_with_a_quote"], c["countries"]))

        r.section("1. What the site serves")
        html, script, waited, named = "", "", 0, []
        for _ in range(52):                     # the pages build takes minutes to reach the edge: wait for it, up to thirteen minutes
            try:
                html = fetch(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000))
                named = re.findall(r'<script[^>]*src="(/jh-dollar-map\.js[^"]*)"', html)
                script = fetch(BASE + named[0]) if named else ""
            except Exception as exc:            # noqa: BLE001
                say("not served yet (%s)" % str(exc)[:100])
            if len(named) == 1 and "JHDollarMap" in script and "JHDollarMapView" in script:      # the script as it stands since the view scrolls inside itself
                break
            time.sleep(15)
            waited += 15
        check(len(named) == 1 and "JHDollarMap.mount(window)" in html and "JH_WS.boot('dollar')" in html, "the Dollar desk's page is served (after %d s), loads the map's script once (%s) and mounts it after the desk boots" % (waited, named))
        check("jh-reskin-skip" in script and "#089981" in script and "#f23645" in script and "#7d7663" in script, "the script as served kept its data colours (%d bytes): the site build did not recolour it" % len(script))
        served = json.loads(fetch(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000)))
        jp_doc = json.loads(fetch(BASE + "/data/dollar-desk/JPY.json?t=%d" % (time.time() * 1000)))
        check(served.get("generated_at") == doc["generated_at"] and jp_doc.get("schema") == "dollar-desk-currency.v1", "the site hands out the desk's document of %s and the yen's own document" % served.get("generated_at"))
        for other in (() if REHEARSAL else ("securities-held-outright.html", "ice-bofa-indices.html", "macro-economic-data.html")):
            if "jh-dollar-map" in fetch(BASE + "/" + other + "?t=%d" % (time.time() * 1000)):
                check(False, "%s was given the map too" % other)

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))

            r.section("2. The Dollar desk exactly as it was")
            page.goto(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-tabs[data-ready='1']", timeout=60000)
            page.wait_for_selector("#macro-body .macro-item[data-symbol]", timeout=60000)
            page.wait_for_timeout(2500)
            g = page.evaluate(VIEW)
            dxy_card = page.evaluate("() => !!document.querySelector(\"#macro-body .macro-item[data-symbol='calc:dxy']\")")
            check(g["macroShown"] and g["viewHidden"] and g["tabs"][0][0] == "indexes" and g["tabs"][0][2] and not g["tabs"][1][2] and "Dollar indexes" in g["title"] and g["search"],
                  "the page opens on his desk, as before: title \"%s\", the search box there, tab \"%s\" on, the map hidden" % (g["title"].strip()[:40], g["tabs"][0][1]))
            check((g["cards"] == CARDS and g["families"] == FAMILIES and dxy_card) or bool(REHEARSAL), "his %d series in %d families are all there, the rebuilt DXY first among them (%d cards, %d families)" % (CARDS, FAMILIES, g["cards"], g["families"]))
            n_cards = g["cards"]
            b1w, st = doc["breadth"]["usd"]["1W"], c["states"]["usd"]["currencies"]
            dx, gold = doc["dollar"]["dxy"], doc["gold"]["spot"]
            check(("%d up" % b1w["up"]) in g["chips"] and ("%d down" % b1w["down"]) in g["chips"] and ("%.2f" % dx["last"]) in g["chips"] and ("$" + group(gold["last"])) in g["chips"]
                  and ("%d pumping" % st["pumping"]) in g["chips"] and ("%d dumping" % st["dumping"]) in g["chips"],
                  "the new bar under his title carries the document's figures: %s" % g["chips"].replace("\n", " / "))
            check(g["wide"] <= 0 and errs == [], "no sideways scroll, no script error (%s)" % errs[:2])
            shots["1-his-desk"] = page.screenshot(type="jpeg", quality=45)

            r.section("3. The World map tab, by a real click")
            page.click("#dw-tabs [data-dwview='map']")
            page.wait_for_selector("#dw-view[data-drawn='1']", timeout=30000)
            page.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
            page.wait_for_timeout(900)
            g = page.evaluate(VIEW)
            say("status: %s" % g["status"])
            say("tiles: %s" % g["tiles"])
            check(not g["viewHidden"] and not g["macroShown"] and g["tabs"][1][2] and not g["search"], "the click shows the map and puts his desk aside (not changed: hidden while the map is shown)")
            check(("%d currencies" % c["currencies"]) in g["status"] and ("%d of %d countries" % (c["countries_with_a_quote"], c["countries"])) in g["status"] and ("$" + group(gold["last"])) in g["status"],
                  "the status line is the document's: %s" % g["status"])
            check(g["lands"] == c["countries"] and g["coloured"] == c["countries_with_a_quote"] and g["has"] == c["countries_with_a_quote"] and g["hatched"] <= c["countries_blank"] and g["labels"] >= 40,
                  "the map draws %d countries (%d outlines and dots), colours %d and hatches the ones with no quote; %d moves are written on it" % (g["lands"], g["lands"], g["coloured"], g["labels"]))
            check(any(("%.2f" % dx["last"]) in t for t in g["tiles"]) and any(("$" + group(gold["last"])) in t for t in g["tiles"]) and len(g["tiles"]) >= 5,
                  "the tiles: the dollar index %.2f, gold $%s, how many currencies are up and down, the strongest and the weakest" % (dx["last"], group(gold["last"])))
            check(g["wide"] <= 0 and errs == [], "no sideways scroll, no script error (%s)" % errs[:2])
            page.evaluate(BRING, '#dm-h-map')
            page.wait_for_timeout(400)
            shots["2-map-against-the-dollar"] = page.screenshot(type="jpeg", quality=55)

            r.section("4. Both layers, both ways of colouring")
            want = {}
            for co in doc["countries"]:
                row = row_of(co)
                key = "BLANK" if not row else (row["usd"]["state"] or "NONE")
                want[key] = want.get(key, 0) + 1
            page.click("#dm-bar [data-smode='state']")
            page.wait_for_timeout(500)
            got = page.evaluate(FILLS)
            check(got == want, "coloured by the rule, against the dollar, every country wears its currency's state: %s" % got)
            lg = page.evaluate(VIEW)["legend"]
            check(lg[:6] == ["Pumping", "Rising", "Holding steady", "Mixed", "Falling", "Dumping"], "the legend names the six states: %s" % lg)
            page.evaluate(BRING, '#dm-h-map')
            page.wait_for_timeout(300)
            shots["3-pumping-to-dumping"] = page.screenshot(type="jpeg", quality=55)
            page.click("#dm-bar [data-layer='gold']")
            page.wait_for_timeout(500)
            want_g = {}
            for co in doc["countries"]:
                row = row_of(co)
                key = "BLANK" if not row else (row["gold"]["state"] or "NONE")
                want_g[key] = want_g.get(key, 0) + 1
            got_g = page.evaluate(FILLS)
            check(got_g == want_g, "against gold the same: %s" % got_g)
            page.click("#dm-bar [data-smode='move']")
            page.wait_for_timeout(300)
            page.click("#dm-bar [data-win='3M']")
            page.wait_for_timeout(500)
            g = page.evaluate(VIEW)
            check("against gold" in g["mapTitle"] and "three months" in g["mapTitle"] and g["coloured"] == c["countries_with_a_quote"], "the gold layer over three months: \"%s\"" % g["mapTitle"])
            pt = page.evaluate(INSIDE, "JPN")
            page.mouse.move(pt[0], pt[1])
            page.wait_for_timeout(350)
            tip = page.evaluate("() => { const t = document.getElementById('dm-tip'); return t && t.style.display !== 'none' ? t.innerText : ''; }")
            jp = by["JPY"]
            check("Japan" in tip and "Japanese yen" in tip and (shown(jp["gold"]["chg"]["3M"]) in numbers(tip) or round(jp["gold"]["chg"]["3M"], 1) in numbers(tip)),
                  "the pointer over Japan reads its currency and the move the document holds (%+.2f%% against gold over three months): %s" % (jp["gold"]["chg"]["3M"], tip.replace("\n", " / ")[:300]))
            page.evaluate(BRING, '#dm-h-map')
            page.wait_for_timeout(300)
            shots["4-against-gold"] = page.screenshot(type="jpeg", quality=55)
            page.click("#dm-bar [data-layer='usd']")
            page.wait_for_timeout(300)
            page.click("#dm-bar [data-win='1M']")
            page.wait_for_timeout(500)

            r.section("5. A currency's sheet, from a click on Japan")
            pt = page.evaluate(INSIDE, "JPN")
            page.mouse.click(pt[0], pt[1])
            page.wait_for_selector("#dm-sheet h3", timeout=10000)
            try:
                page.wait_for_selector("#dm-sheet .dm-chartbox", timeout=20000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(700)
            sh = page.evaluate("""() => ({ h: (document.querySelector('#dm-sheet h3') || {}).innerText, quote: (document.querySelector('.dm-quote') || {}).innerText, who: (document.querySelector('.dm-who') || {}).innerText,
                rows: [...document.querySelectorAll('table.dm-win tbody tr')].map(t => t.innerText.replace(/\\t/g, ' | ')), tiles: [...document.querySelectorAll('#dm-sheet .dm-tile')].map(e => e.innerText.replace(/\\n/g, ' | ')),
                charts: document.querySelectorAll('#dm-sheet .dm-chartbox').length, since: (document.querySelector('#dm-sheet-more .dm-row .dm-dim') || {}).innerText || '' })""")
            say("sheet: %s | %s | %s" % (sh["h"], sh["quote"], sh["who"]))
            for row_text in sh["rows"]:
                say("  %s" % row_text)
            want_usd = [shown(jp["usd"]["chg"][w]) for w in doc["windows"]]
            want_gold = [shown(jp["gold"]["chg"][w]) for w in doc["windows"]]
            check(sh["h"] == "Japanese yen" and len(sh["rows"]) == 3 and numbers(sh["rows"][0]) == want_usd and numbers(sh["rows"][1]) == want_gold
                  and jp["usd"]["state"].lower() in sh["rows"][0].lower().replace("holding steady", "steady") and "Country: Japan" in (sh["who"] or ""),
                  "a real click on Japan opens the yen's sheet; its seven moves against the dollar and against gold are the document's: %s / %s" % (want_usd, want_gold))
            check(("%.2f" % jp["per_usd"]) in (sh["quote"] or "") and len(sh["tiles"]) >= 4 and sh["charts"] == 3, "the quote (%.2f for one dollar), %d tiles and %d charts from the yen's own document" % (jp["per_usd"], len(sh["tiles"]), sh["charts"]))
            page.click("#dm-sheet-more [data-range='ALL']")
            page.wait_for_timeout(600)
            since = page.evaluate("() => (document.querySelector('#dm-sheet-more .dm-row .dm-dim') || {}).innerText || ''")
            page.evaluate(BRING, "#dm-sheet-more")
            page.wait_for_timeout(300)
            box = page.evaluate("() => { const q = document.querySelector('#dm-sheet .dm-chartbox svg').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            page.mouse.move(box[0] + box[2] * 0.6, box[1] + box[3] * 0.5)
            page.wait_for_timeout(300)
            read = page.evaluate("() => (document.querySelector('#dm-sheet .dm-chartbox .dm-read em') || {}).innerText || ''")
            years = re.findall(r"(\d{4})", since)
            check(bool(years) and int(years[-1]) <= 2010 and "Against the dollar" in read and "Against gold" in read, "everything the bank holds, month by month (%s); the pointer on the chart reads a day: %s" % (since, read[:140]))
            page.evaluate(BRING, '#dm-sheet')
            page.wait_for_timeout(300)
            shots["5-the-yens-sheet"] = page.screenshot(type="jpeg", quality=55)
            moved = page.evaluate("() => [window.scrollY, document.querySelector('#macro-modal .heatmap-content').getBoundingClientRect().width, document.documentElement.clientWidth]")
            check(moved[0] == 0 and moved[1] >= moved[2] - 2, "opening a sheet scrolls the map's own view, not the page around the desk (the page is at %d px); the map's view fills the width (%d of %d px)" % (moved[0], moved[1], moved[2]))

            r.section("6. Pumping, holding steady, dumping: the three boards")
            lists = doc["lists"]["usd"]
            g = page.evaluate(VIEW)
            bd = {b[0]: b for b in g["boards"]}
            ok_boards = all(k in bd and ("%d currenc" % len(lists[k])) in bd[k][2] and bd[k][1] == min(8, len(lists[k])) for k in ("pumping", "steady", "dumping"))
            check(ok_boards, "the three boards hold the document's lists: %d pumping, %d holding steady, %d dumping (each shows eight)" % (len(lists["pumping"]), len(lists["steady"]), len(lists["dumping"])))
            biggest = max(("pumping", "steady", "dumping"), key=lambda k: len(lists[k]))
            if len(lists[biggest]) > 8:
                page.click(".dm-board[data-board='%s'] [data-open]" % biggest)
                page.wait_for_timeout(400)
                n_open = page.evaluate("(k) => document.querySelectorAll(\".dm-board[data-board='\" + k + \"'] .dm-item\").length", biggest)
                check(n_open == len(lists[biggest]), "\"Show all\" opens the whole %s list: %d of %d" % (biggest, n_open, len(lists[biggest])))
            first = page.evaluate("() => { const e = document.querySelector(\".dm-board[data-board='dumping'] .dm-item\"); return e ? [e.getAttribute('data-ccy'), e.innerText.replace(/\\n/g, ' | ')] : null; }")
            if first:
                d0 = by[first[0]]
                check(first[0] == lists["dumping"][0] and round(d0["usd"]["chg"]["1M"], 1) in numbers(first[1]),
                      "the first on the dumping board is the document's weakest over a month, %s %+.1f%%: %s" % (first[0], d0["usd"]["chg"]["1M"], first[1][:120]))
                page.click(".dm-board[data-board='dumping'] .dm-item")
                page.wait_for_timeout(600)
                check(page.evaluate("() => (document.querySelector('#dm-sheet h3') || {}).innerText") == d0["name"], "a click on it opens its sheet: %s" % d0["name"])
            page.evaluate(BRING, '#dm-h-boards')
            page.wait_for_timeout(300)
            shots["6-the-three-boards"] = page.screenshot(type="jpeg", quality=55)

            r.section("7. Every country: whole, both ways, by country and by currency")
            cell = """() => [...document.querySelectorAll('#dm-t tbody tr')].map(t => [t.getAttribute('data-iso') || t.getAttribute('data-ccy'), t.children[5].innerText])"""
            rows = page.evaluate(cell)
            have = [(k, numbers(v)[0]) for k, v in rows if numbers(v)]
            want_first = max((co for co in doc["countries"] if row_of(co) and "1M" in row_of(co)["usd"]["chg"]), key=lambda co: row_of(co)["usd"]["chg"]["1M"])
            check(len(rows) == c["countries"] and all(have[i][1] >= have[i + 1][1] for i in range(len(have) - 1)) and abs(have[0][1] - shown(row_of(want_first)["usd"]["chg"]["1M"])) < 0.011
                  and all(not numbers(v) for _, v in rows[len(have):]),
                  "%d rows, the largest one-month gain first (%s %+.2f%%), the %d with nothing held last" % (len(rows), have[0][0], have[0][1], len(rows) - len(have)))
            page.click("#dm-t th[data-sort='m1M']")
            page.wait_for_timeout(400)
            rows2 = page.evaluate(cell)
            have2 = [(k, numbers(v)[0]) for k, v in rows2 if numbers(v)]
            check(all(have2[i][1] <= have2[i + 1][1] for i in range(len(have2) - 1)) and all(not numbers(v) for _, v in rows2[len(have2):]), "a click on the heading turns it over: the largest fall first (%s %+.2f%%), nothing-held still last" % (have2[0][0], have2[0][1]))
            sample = [k for k in ("BRA", "JPN", "DEU", "IND", "TUR", "ZAF", "USA", "ECU") if k in cby and row_of(cby[k])]
            got = dict(rows2)
            bad = [k for k in sample if abs(numbers(got[k])[0] - shown(row_of(cby[k])["usd"]["chg"]["1M"])) > 0.011]
            check(not bad, "the cells are the document's: %s" % ", ".join("%s %s" % (k, got[k]) for k in sample))
            page.click("#dm-tools [data-unit='ccy']")
            page.wait_for_timeout(400)
            n_ccy = page.evaluate("() => document.querySelectorAll('#dm-t tbody tr').length")
            page.fill("#dm-find", "peso")
            page.wait_for_timeout(400)
            pesos = page.evaluate("() => [...document.querySelectorAll('#dm-t tbody tr')].map(t => t.children[0].innerText)")
            want_pesos = sorted(x["name"] for x in doc["currencies"] if "peso" in x["name"].lower())
            check(n_ccy == c["currencies"] and sorted(pesos) == want_pesos and len(pesos) >= 5, "by currency: %d rows; searching \"peso\" leaves %d: %s" % (n_ccy, len(pesos), ", ".join(pesos)))
            page.fill("#dm-find", "")
            page.click("#dm-tools [data-unit='country']")
            page.wait_for_timeout(300)
            page.click("#dm-tools [data-region='eur']")
            page.wait_for_timeout(400)
            n_eur = page.evaluate("() => document.querySelectorAll('#dm-t tbody tr').length")
            check(n_eur == sum(1 for co in doc["countries"] if co["region"] == "eur"), "by region: Europe has %d countries" % n_eur)
            page.click("#dm-tools [data-region='']")
            page.evaluate(BRING, '#dm-h-table')
            page.wait_for_timeout(400)
            shots["7-every-country"] = page.screenshot(type="jpeg", quality=50)
            chk = page.evaluate("() => (document.getElementById('dm-check') || {}).innerText || ''")
            m = re.search(r"for (\d+) of (\d+) currencies", chk)
            check(bool(m) and m.group(1) == m.group(2) and int(m.group(2)) >= 100, "the page's own check of the engine: %s" % chk[:200])

            r.section("8. Back to his desk, and the choice kept")
            page.click("#dw-tabs [data-dwview='indexes']")
            page.wait_for_timeout(900)
            g = page.evaluate(VIEW)
            check(g["macroShown"] and g["viewHidden"] and g["cards"] == n_cards and g["search"], "one click returns his desk with its %d series and its search box" % g["cards"])
            page.click("#dw-tabs [data-dwview='map']")
            page.wait_for_timeout(400)
            page.goto(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-tabs[data-ready='1']", timeout=60000)
            page.wait_for_timeout(1500)
            g = page.evaluate(VIEW)
            check(not g["viewHidden"] and g["tabs"][1][2], "the tab last chosen is the one the page opens on next time (the map here)")
            page.click("#dw-tabs [data-dwview='indexes']")
            page.wait_for_timeout(300)
            check(errs == [], "no script error in the whole visit (%s)" % errs[:3])
            ctx.close()

            r.section("9. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            page.goto(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-tabs[data-ready='1']", timeout=60000)
            page.wait_for_timeout(1500)
            g0 = page.evaluate(VIEW)
            check(g0["macroShown"] and g0["wide"] <= 0, "390 px wide, his desk first: the bar fits, the page is %d px wider than the screen" % g0["wide"])
            page.goto(BASE + "/dollar-indexes.html?view=map&c=BRA&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-view[data-drawn='1']", timeout=60000)
            page.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
            page.wait_for_timeout(1500)
            ph = page.evaluate(VIEW)
            mapw = page.evaluate("() => Math.round(document.querySelector('#dm-map svg').getBoundingClientRect().width)")
            inner = page.evaluate("() => { const v = document.getElementById('dw-view'); return v.scrollWidth - v.clientWidth; }")
            tables = page.evaluate("() => [...document.querySelectorAll('#dw-view table')].map(t => { const x = t.closest('.dm-x'); return x ? getComputedStyle(x).overflowX : null; })")
            check(ph["wide"] <= 0 and inner <= 0 and mapw > 300 and ph["sheet"] == "Brazilian real" and perrs == [] and tables and all(t == "auto" for t in tables),
                  "the link ?view=map&c=BRA opens the map with %s; the page is %d px wider than the screen, the map %d px, %d tables each in its own scroll box, errors %s" % (ph["sheet"], ph["wide"], mapw, len(tables), perrs[:2]))
            page.evaluate(BRING, '#dm-h-map')
            page.wait_for_timeout(400)
            shots["9-phone-map"] = page.screenshot(type="jpeg", quality=50)
            page.evaluate(BRING, '#dm-sheet')
            page.wait_for_timeout(400)
            shots["9a-phone-sheet"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()

            r.section("10. chart.html: the Dollar button, then the map inside the chart")
            if REHEARSAL:
                raise SystemExit("rehearsal: sections 1-9 done, %d failed%s" % (len(fails), "".join("\n   " + f for f in fails)))
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-usd", timeout=45000, state="attached")
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate("() => { const all = [...document.querySelectorAll('button.wsdesk')]; const b = document.getElementById('btn-usd'); return { ids: all.map(x => x.id), label: b.querySelector('.l').textContent, title: b.title }; }")
            ids = bar["ids"]
            check(ids.count("btn-usd") == 1 and len(ids) == len(set(ids)) == 48, "the chart's bar is as it was: %d desk buttons, one Dollar button (\"%s\")" % (len(ids), bar["label"]))
            page.mouse.move(700, 3)                 # the toolbar hides until the pointer reaches the top edge
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(400)
            page.evaluate("() => document.getElementById('btn-usd').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(300)
            box = page.evaluate("() => { const q = document.getElementById('btn-usd').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            shots["8-chart-bar"] = page.screenshot(type="jpeg", quality=85, clip={"x": max(0, min(box[0] - 420, 700)), "y": max(0, box[1] - 14), "width": 900, "height": box[3] + 30})
            try:
                page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                page.click("#btn-usd", timeout=6000)
                how = "a real click at %s" % [round(x) for x in box[:2]]
            except Exception as exc:            # noqa: BLE001
                how = None
                say("the pointer could not click it (%s)" % str(exc)[:120])
            check(bool(how), "the pointer reaches his Dollar button and clicks it (%s)" % how)
            if not how:
                page.evaluate("() => document.getElementById('btn-usd').click()")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src2 = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            n_has, f_status, cards_in, opened_on = 0, "", 0, None
            try:
                inner = page.frame_locator("#ws-overlay iframe")
                inner.locator("#dw-tabs[data-ready='1']").wait_for(timeout=60000)
                inner.locator("#macro-body .macro-item[data-symbol]").first.wait_for(timeout=60000)
                page.wait_for_timeout(1200)
                cards_in = inner.locator("#macro-body .macro-item[data-symbol]").count()
                opened_on = inner.locator("#dw-tabs .dw-tab.on").get_attribute("data-dwview")
                shots["8a-his-desk-in-the-chart"] = page.screenshot(type="jpeg", quality=45)
                inner.locator("#dw-tabs [data-dwview='map']").click()
                inner.locator("#dw-view[data-drawn='1']").wait_for(timeout=30000)
                inner.locator("#dm-map .dm-land.has").first.wait_for(timeout=30000)
                page.wait_for_timeout(1000)
                n_has = inner.locator("#dm-map .dm-land.has").count()
                f_status = inner.locator("#dm-status").inner_text()
            except Exception as exc:            # noqa: BLE001
                say("the desk inside the chart was not read: %s" % str(exc)[:200])
            check("dollar-indexes.html" in (src2 or "") and opened_on == "indexes" and cards_in == CARDS, "the click opens his Dollar desk inside the chart as before: %s, on his own tab, %d series" % (src2, cards_in))
            check(n_has == c["countries_with_a_quote"] and ("%d currencies" % c["currencies"]) in f_status, "one more click, on \"World map\", and the map is there inside the chart: %d countries coloured, the same status line" % n_has)
            page.wait_for_timeout(500)
            shots["9b-the-map-in-the-chart"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), as_of=doc["as_of"]["currencies"], currencies=c["currencies"], countries=c["countries_with_a_quote"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: his Dollar desk is as it was, and the world map of every currency against the dollar and against gold works beside it, on the site and inside the chart")


if __name__ == "__main__":
    main()
