#!/usr/bin/env python3
"""ops 7042 - LIVE PROOF, real browser, READ-ONLY: the Dollar desk as ONE page - the world map on top, his indexes under it.

Rewritten in place on 2026-11-29 for Khalid's "the Dollar icon should open on the map first with my indexes. map on top, index
below it. also map should show dollar shortage and also all the different dollar index and data in fred should show up on the
map" (the two-tab page this op proved in the morning no longer exists).

  1  what the site serves                         6  FRED on the map: all 103 series, the cards' own figures
  2  one page: the map first, his 103 cards under  7  his desk redraws, is searched, the map is hidden: nothing breaks
  3  the map he already had (dollar, gold, sheet)  8  a phone
  3b the countries drawn from the BIS's month-ends
  4  the dollar indexes on the map                 9  chart.html: the Dollar button opens the same page
  5  the dollar shortage on the map

Every figure is compared with the document in the bucket, read here with boto3, and the cards' own arithmetic is asked of his
desk's own code in the page (MacroData.fetchMetric).  Nothing is written, invoked or changed.  Re-runnable.
DM_PROOF_REHEARSAL=<local site> rehearses sections 1-8 without his cards' figures (a local copy cannot reach the data worker).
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
  const v = q('#dw-view'), mb = q('#macro-body'), map = q('#dm-map'), cat = mb.querySelector('.macro-cat'), wrap = q('.dm-mapwrap');
  const top = (e) => e ? Math.round(e.getBoundingClientRect().top - mb.getBoundingClientRect().top + mb.scrollTop) : null;
  const st = {}; all('#macro-body .macro-item').forEach(c => { const k = c.dataset.metricState || 'none'; st[k] = (st[k] || 0) + 1; });
  return {
    nav: all('#dw-tabs .dw-tab').map(e => [e.getAttribute('data-dwgo') || 'hide', e.innerText.trim(), e.classList.contains('on')]), at: q('#dw-tabs').getAttribute('data-at'), navH: Math.round(q('#dw-tabs').getBoundingClientRect().height),
    first: mb.firstElementChild && mb.firstElementChild.id, hidden: !v || v.hidden, views: all('#dw-view').length, cards: all('#macro-body .macro-item[data-symbol]').length, families: all('#macro-body .macro-cat').length,
    title: (q('#macro-modal-title') || {}).innerText || '', search: !!q('#macro-search-input') && getComputedStyle(q('#macro-search-input')).display !== 'none', tools: ['macro-add-series', 'macro-add-category', 'macro-reset'].filter(i => q('#' + i) && getComputedStyle(q('#' + i)).display !== 'none').length,
    overflow: getComputedStyle(mb).overflowY, scroll: [Math.round(mb.scrollTop), mb.scrollHeight, mb.clientHeight], mapTop: top(wrap), mapBottom: wrap ? top(wrap) + Math.round(wrap.getBoundingClientRect().height) : null, deskTop: top(cat),
    catWidth: cat ? Math.round(cat.getBoundingClientRect().width) : null, viewWidth: v ? Math.round(v.getBoundingClientRect().width) : null, states: st,
    status: (q('#dm-status') || {}).innerText || '', mapTitle: (q('#dm-map-title') || {}).innerText || '', coloured: map ? +map.getAttribute('data-coloured') : null, layer: v ? v.getAttribute('data-maplayer') : null,
    lands: all('#dm-map .dm-land').length, has: all('#dm-map .dm-land.has').length, labels: all('#dm-map .dm-map-lbl').map(e => e.textContent), legend: all('#dm-legend span').map(e => e.innerText.trim()),
    layers: all('#dm-bar [data-layer]').map(e => [e.getAttribute('data-layer'), e.innerText.trim(), e.classList.contains('on')]),
    boards: all('.dm-board').map(e => [e.getAttribute('data-board'), e.querySelectorAll('.dm-item').length, (e.querySelector('h3') || {}).innerText.replace(/\\n/g, ' ')]),
    rows: all('#dm-t tbody tr').length, tableShown: !!q('#dm-fold-table') && !q('#dm-fold-table').hidden, sheet: (q('#dm-sheet h3') || {}).innerText || null,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth
  };
}"""
INSIDE = """(iso) => { const e = document.querySelector("#dm-map [data-iso='" + iso + "']"); if (!e) return null; window.JHDollarMapView.bring(document.querySelector('.dm-mapwrap'), false); const r = e.getBoundingClientRect();
  for (let i = 1; i < 40; i++) for (let j = 1; j < 40; j++) { const x = r.left + r.width * i / 40, y = r.top + r.height * j / 40; if (document.elementFromPoint(x, y) === e) return [x, y]; } return null; }"""
FILLS = """() => { const J = window.JHDollarMap, out = {}; [...document.querySelectorAll('#dm-map .dm-land')].forEach(e => { const f = (e.getAttribute('fill') || '').toLowerCase();
  const k = f === J.PALETTES.rg.none ? 'none' : /dm-hatch/.test(f) ? 'blank' : f === '#4a422f' ? 'line' : 'coloured'; out[k] = (out[k] || 0) + 1; }); return out; }"""
METRIC = """async (sid) => { const card = window.JHDollarMapView.cardOf(sid); if (!card) return { missing: 'card' }; const sym = card.getAttribute('data-symbol');
  try { const m = await MacroData.fetchMetric(sym); return { sym: sym, last: m.last, asof: m.asof, changes: m.changes }; } catch (e) { return { sym: sym, error: String(e).slice(0, 120) }; } }"""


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


def main():
    from ops_report import report
    A = load("ops_6846")
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text, width=1500):
            r.log(str(text)[:width])

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7042 - the Dollar desk as one page (map on top, his indexes under it) on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        if REHEARSAL:
            doc = json.loads(fetch(BASE + "/data/dollar-desk.json"))
        else:
            import boto3
            doc = json.loads(boto3.client("s3", region_name=REGION).get_object(Bucket=LIVE, Key="data/dollar-desk.json")["Body"].read())
        by = {x["ccy"]: x for x in doc["currencies"]}
        cby = {c["iso3"]: c for c in doc["countries"]}
        c = doc["counts"]
        fred, baskets, short = doc.get("fred") or {}, doc.get("baskets") or {}, doc.get("shortage") or {}
        series, gauges, swaps, holders = fred.get("series") or {}, short.get("gauges") or {}, short.get("swaps") or {}, short.get("holders") or {}
        say("the document in the bucket: %s %s, generated %s, as of %s; %d currencies, %d of %d countries; %s cards, %d measures, %d central banks, %d holders" % (
            doc["schema"], doc["version"], doc["generated_at"], doc["as_of"], c["currencies"], c["countries_with_a_quote"], c["countries"], fred.get("cards"), len(gauges.get("measures") or {}), len(swaps.get("banks") or []), len(holders.get("rows") or [])))
        check(doc["version"] >= "1.1.0" and fred.get("cards") == CARDS and not fred.get("missing") and len(gauges.get("measures") or {}) == 15 and len(swaps.get("banks") or []) >= 10 and len(holders.get("rows") or []) >= 20,
              "the engine's document carries the three new blocks whole: every card, the baskets, the shortage (cards without a reading: %s; refused: %s)" % (fred.get("missing"), fred.get("errors")))

        def on_map(isos):
            return [i for i in isos if i in cby]

        r.section("1. What the site serves")
        html, script, waited, named = "", "", 0, []
        for _ in range(52):                     # the pages build takes minutes to reach the edge: wait for it, up to thirteen minutes
            try:
                html = fetch(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000))
                named = re.findall(r'<script[^>]*src="(/jh-dollar-map\.js[^"]*)"', html)
                script = fetch(BASE + named[0]) if named else ""
            except Exception as exc:            # noqa: BLE001
                say("not served yet (%s)" % str(exc)[:100])
            if len(named) == 1 and "macroBody.insertBefore(host, macroBody.firstChild)" in script and "dollarFacts" in script and "monthlyOnly" in script:     # the one-page script that knows the monthly currencies
                break
            time.sleep(15)
            waited += 15
        check(len(named) == 1 and "JHDollarMap.mount(window)" in html and "JH_WS.boot('dollar')" in html and "macroBody.insertBefore(host, macroBody.firstChild)" in script,
              "the Dollar desk's page is served (after %d s), loads the map's script once (%s) and it is the one-page script" % (waited, named))
        check("jh-reskin-skip" in script and "#089981" in script and "#f23645" in script and "#F0B429" in script, "the script as served kept its data colours (%d bytes): the site build did not recolour it" % len(script))
        served = json.loads(fetch(BASE + "/data/dollar-desk.json?t=%d" % (time.time() * 1000)))
        check(served.get("generated_at") == doc["generated_at"], "the site hands out the desk's document of %s" % served.get("generated_at"))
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

            def J(expr, arg=None):
                return page.evaluate("(a) => { const J = window.JHDollarMap; return " + expr + "; }", arg)

            def go(view):
                page.evaluate("(v) => window.JHDollarMapView.setView(v, false)", view)
                page.wait_for_timeout(350)

            def shot(name, quality=50):
                page.wait_for_timeout(350)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. One page: the map first, his indexes under it")
            page.goto(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-view[data-drawn='1']", timeout=60000)
            page.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
            page.wait_for_timeout(1800)
            g = page.evaluate(VIEW)
            say("the bar: %s; where things begin inside his scroll box: map %s to %s, his first family %s; widths: map block %s, his cards %s" % ([x[1] for x in g["nav"]], g["mapTop"], g["mapBottom"], g["deskTop"], g["viewWidth"], g["catWidth"]))
            check(g["first"] == "dw-view" and not g["hidden"] and g["views"] == 1 and g["layer"] == "usd" and g["coloured"] == c["countries_with_a_quote"] and g["scroll"][0] == 0 and g["at"] == "map" and g["mapTop"] < 300,
                  "the page opens on the map: it is the first thing in his desk's scroll box, drawn, %s of %d countries coloured (%s)" % (g["coloured"], c["countries"], g["mapTitle"][:60]))
            check(g["cards"] == CARDS and g["families"] == FAMILIES and g["deskTop"] > g["mapBottom"] and "Dollar indexes" in g["title"] and g["search"] and g["tools"] == 3,
                  "his indexes are under it on the same page: %d series in %d families, his title, search box and three buttons in place above" % (g["cards"], g["families"]))
            check(g["overflow"] == "auto" and g["scroll"][1] > g["scroll"][2] * 3 and g["catWidth"] == 964 and g["viewWidth"] > 1300 and g["wide"] <= 0,
                  "his scroll box is still the one thing that scrolls (%s), his cards keep their width (%s px) and the map takes the page's (%s px)" % (g["overflow"], g["catWidth"], g["viewWidth"]))
            started = sum(v for k, v in g["states"].items() if k not in ("none", "queued"))
            check(started <= 24, "his cards still load only as he reaches them: %d of %d have begun (%s)" % (started, g["cards"], g["states"]))
            check([x[0] for x in g["nav"]] == ["map", "short", "fred", "indexes", "hide"] and "Dollar indexes" in g["nav"][3][1] and [x[0] for x in g["layers"]] == ["usd", "gold", "idx", "short", "cot"],
                  "the bar above jumps to the map, the shortage, FRED and his indexes; the map offers five layers: %s" % [x[1] for x in g["layers"]])
            shot("1-opens-on-the-map")
            page.click("#dw-tabs [data-dwgo='indexes']")
            page.wait_for_timeout(1300)
            g2 = page.evaluate(VIEW)
            check(abs(g2["scroll"][0] - (g2["deskTop"] - 8)) <= 3 and g2["at"] == "indexes", "\"Dollar indexes\" in the bar lands on his first family (scrolled to %s of %s)" % (g2["scroll"][0], g2["deskTop"]))
            if not REHEARSAL:
                try:
                    page.wait_for_function("() => document.querySelectorAll('#macro-body .macro-item[data-metric-state=ready]').length >= 6", timeout=90000)
                except Exception:               # noqa: BLE001
                    pass
                g3 = page.evaluate(VIEW)
                last = page.evaluate("() => { const all = [...document.querySelectorAll('#macro-body .macro-item')]; return all[all.length - 1].dataset.metricState || 'none'; }")
                check(g3["states"].get("ready", 0) >= 6 and last in ("none", "queued"), "his cards read as before once he is there (%s), and the last card of the desk has not begun (%s)" % (g3["states"], last))
            shot("2-his-indexes-under-it")
            go("map")

            r.section("3. The map he already had: against the dollar, against gold, a country's sheet, the boards, the table")
            page.click("#dm-bar [data-layer='gold']")
            page.wait_for_timeout(500)
            gg = page.evaluate(VIEW)
            gold_n = sum(1 for k in doc["countries"] if not k.get("why_blank") and by.get(k["ccy"]) and (by[k["ccy"]].get("gold") or {}).get("chg", {}).get("1M") is not None)
            check(gg["layer"] == "gold" and gg["coloured"] == gold_n and "against gold" in gg["mapTitle"], "against gold: %d countries coloured (the document says %d)" % (gg["coloured"], gold_n))
            page.click("#dm-bar [data-layer='usd']")
            page.click("#dm-bar [data-smode='state']")
            page.wait_for_timeout(400)
            lg = page.evaluate(VIEW)["legend"]
            check(len(lg) == 7 and lg[0] == "Pumping" and lg[5] == "Dumping", "pumping to dumping: the legend reads %s" % lg[:6])
            page.click("#dm-bar [data-smode='move']")
            pt = page.evaluate(INSIDE, "JPN")
            page.mouse.click(pt[0], pt[1])
            page.wait_for_selector("#dm-sheet h3", timeout=10000)
            page.wait_for_timeout(600)
            facts = page.evaluate("() => [...document.querySelectorAll('#dm-sheet .dm-fact')].map(e => e.innerText.replace(/\\n/g, ' | '))")
            jp, boj = by["JPY"], next(b for b in swaps["banks"] if b["ccy"] == "JPY")
            hj = next(x for x in holders["rows"] if x["iso3"] == "JPN")
            dxy_w = next(m["w"] for m in baskets["dxy"]["members"] if m["ccy"] == "JPY")
            win = page.evaluate("() => [...document.querySelectorAll('#dm-sheet table.dm-win tbody tr')][0].innerText")
            check(page.evaluate(VIEW)["sheet"] == jp["name"] and shown(jp["usd"]["chg"]["1M"]) in numbers(win), "a click on Japan opens the %s's sheet; one month against the dollar %s" % (jp["name"], jp["usd"]["chg"]["1M"]))
            check(len(facts) == 4 and ("DXY %.1f%%" % dxy_w) in facts[0] and J("J.fmtUsd(a)", boj["peak"]["usd"]) in facts[1] and "{:,.0f}".format(hj["bn"]) in facts[2] and "DEXJPUS" in facts[3] and J("J.fmtQuote(a)", series["DEXJPUS"]["last"]) in facts[3],
                  "the sheet now says what the dollar side knows of Japan: %s" % [f[:90] for f in facts])
            go("map")
            shot("3-japan-sheet")
            page.click("#dm-sheet [data-close]")
            bd = {b[0]: b for b in page.evaluate(VIEW)["boards"]}
            lists = doc["lists"]["usd"]
            check(all(("%d currenc" % len(lists[k])) in bd[k][2] and bd[k][1] == min(5, len(lists[k])) for k in ("pumping", "steady", "dumping")), "the three boards: %s" % [bd[k][2] for k in ("pumping", "steady", "dumping")])
            more = page.locator(".dm-board[data-board='dumping'] [data-open]")
            if more.count():
                more.click()
                page.wait_for_timeout(300)
                n_all = page.locator(".dm-board[data-board='dumping'] .dm-item").count()
                check(n_all == len(lists["dumping"]), "\"Show all\" opens the whole list of the dumping: %d" % n_all)
            t0 = page.evaluate(VIEW)
            page.click("#dw-view [data-fold='table']")
            page.wait_for_timeout(400)
            t1 = page.evaluate(VIEW)
            page.click("#dm-t th[data-sort='m1M']")
            page.wait_for_timeout(300)
            col = page.evaluate("() => [...document.querySelectorAll('#dm-t tbody tr')].map(tr => tr.children[5].innerText)")
            vals = [numbers(x)[0] for x in col if numbers(x)]
            page.click("#dm-t th[data-sort='m1M']")
            page.wait_for_timeout(300)
            col2 = page.evaluate("() => [...document.querySelectorAll('#dm-t tbody tr')].map(tr => tr.children[5].innerText)")
            vals2 = [numbers(x)[0] for x in col2 if numbers(x)]
            check(not t0["tableShown"] and t1["tableShown"] and t1["rows"] == c["countries"] and (vals == sorted(vals) or vals == sorted(vals, reverse=True)) and vals2 == vals[::-1],
                  "the table of every country is one click away (folded so his indexes are nearer): %d rows, sorted both ways on a column" % t1["rows"])
            page.click("#dw-view [data-fold='table']")

            r.section("3b. The countries no price bank quotes: the BIS's month-ends")
            mo = (doc.get("monthly") or {}).get("drawn") or []
            MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

            def month_of(period):
                return "%s %s" % (MON[int(period[5:7]) - 1], period[:4])
            if not mo:
                say("this document draws no country from the BIS's month-ends: nothing to check here")
            else:
                go("map")
                v = page.evaluate(VIEW)
                note = page.evaluate("() => document.getElementById('dm-map-note').innerText")
                named = [(cby[x["countries"][0]]["name"], month_of(x["period"])) for x in mo]
                check(v["coloured"] == c["countries_with_a_quote"] and all("%s (%s)" % nm in note for nm in named) and ("%d of the countries from the BIS" % c["countries_monthly"]) in v["status"],
                      "over a month %d countries are coloured, %d of them from the BIS's month-ends, and the map names each with its month: %s" % (v["coloured"], c["countries_monthly"], named))
                page.click("#dm-bar [data-win='1W']")
                page.wait_for_timeout(450)
                v = page.evaluate(VIEW)
                hatched = page.evaluate("() => [...document.querySelectorAll('#dm-map .dm-land')].filter(e => /dm-hatch/.test(e.getAttribute('fill') || '')).length")
                want = sum(1 for k in doc["countries"] if (k.get("why_blank") or k.get("monthly")) and not k.get("dot"))
                check(v["coloured"] == c["countries_with_a_quote"] - c["countries_monthly"] and hatched == want,
                      "over a week they are hatched, not painted: %d countries coloured, %d hatched (%d blank and %d monthly)" % (v["coloured"], hatched, c["countries_blank"], c["countries_monthly"]))
                page.click("#dm-bar [data-win='1M']")
                page.wait_for_timeout(350)
                pick = next((x for x in mo if not x["fixed"]), mo[0])
                iso, row = pick["countries"][0], by[pick["ccy"]]
                pt = page.evaluate(INSIDE, iso)
                page.mouse.click(pt[0], pt[1])
                page.wait_for_selector("#dm-sheet .dm-monthly-tile", timeout=10000)
                page.wait_for_timeout(1200)
                sh = page.evaluate("() => ({ h: document.querySelector('#dm-sheet h3').innerText, tile: document.querySelector('.dm-monthly-tile').innerText.replace(/\\n/g, ' | '), quote: document.querySelector('#dm-sheet .dm-quote').innerText, cells: [...document.querySelector('#dm-sheet table.dm-win tbody tr').children].map(td => td.innerText), charts: document.querySelectorAll('#dm-sheet-more .dm-chartbox').length, range: (document.querySelector('#dm-sheet-more .dm-row') || {}).innerText || '' })")
                want_1m = row["usd"]["chg"].get("1M")
                check(sh["h"] == row["name"] and ("End of " + month_of(row["period"])) in sh["tile"] and ("BIS's month-end of " + month_of(row["period"])) in sh["quote"] and sh["cells"][1].strip() in ("–", "-") and sh["cells"][2].strip() in ("–", "-")
                      and (want_1m is None or shown(want_1m) in numbers(sh["cells"][3])) and sh["charts"] >= 2 and "month-ends only" in sh["range"],
                      "a click on %s opens the %s: %s to the dollar at the end of %s, no day and no week, a month %s; its history is drawn from month-ends (%d charts)" % (
                          cby[iso]["name"], row["name"], row["per_usd"], month_of(row["period"]), want_1m, sh["charts"]))
                page.evaluate("() => window.JHDollarMapView.bring(document.getElementById('dm-sheet'), false)")
                shot("3b-a-monthly-currency")
                page.click("#dm-sheet [data-close]")
                page.click("#dw-view [data-fold='table']")
                page.wait_for_timeout(300)
                tags = page.evaluate("() => document.querySelectorAll('#dm-t .dm-monthly').length")
                page.click("#dw-view [data-fold='table']")
                page.click("#dw-view [data-fold='method']")
                page.wait_for_timeout(300)
                why = page.evaluate("() => [...document.querySelectorAll('#dm-blank li')].map(e => e.innerText)")
                page.click("#dw-view [data-fold='method']")
                check(tags == c["countries_monthly"] and len(why) == c["countries_blank"] == len(doc["blank"]) and all(b["why"][:60] in w for b, w in zip(doc["blank"], why)),
                      "the table marks the %d monthly countries, and each of the %d still blank says why: %s" % (tags, len(why), [w[:70] for w in why]))

            r.section("4. The dollar indexes on the map")
            page.click("#dm-bar [data-layer='idx']")
            page.wait_for_timeout(600)
            for sid, key in (("calc:dxy", "dxy"), ("DTWEXBGS", "broad"), ("DTWEXAFEGS", "afe"), ("DTWEXEMEGS", "eme")):
                page.click("#dm-bar [data-idx='%s']" % sid)
                page.wait_for_timeout(500)
                v = page.evaluate(VIEW)
                s, bk = series[sid], baskets[key]
                want = sum(1 for m in bk["members"] for i in on_map(m["iso"]) if (by.get(m["ccy"], {}).get("usd") or {}).get("chg", {}).get("1M") is not None)
                head = page.evaluate("() => { const e = document.querySelector('.dm-ix'); return { id: e.getAttribute('data-ix'), text: e.innerText.replace(/\\n/g, ' | '), chg: [...e.querySelectorAll('.dm-ix-chg [data-h]')].map(x => [x.getAttribute('data-h'), x.innerText.replace(/\\n/g, ' ')]) }; }")
                got = {h: (numbers(t) or [None])[0] for h, t in head["chg"]}
                rows = page.evaluate("() => [...document.querySelectorAll('#dm-members tbody tr')].map(tr => [tr.getAttribute('data-ccy'), tr.children[2].innerText, tr.children[4].innerText, tr.children[tr.children.length - 1].innerText])")
                total = sum(-m["w"] / 100.0 * by[m["ccy"]]["usd"]["chg"]["1M"] for m in bk["members"])
                said = page.evaluate("() => (document.getElementById('dm-members-sum') || {}).innerText || ''")
                ok = (head["id"] == sid and v["coloured"] == want and s["title"] in head["text"] and J("J.fmtQuote(a)", s["last"]) in head["text"] and all(got[h] == shown(s["chg"][h]) for h in "WMQY" if s["chg"][h] is not None)
                      and [x[0] for x in rows] == [m["ccy"] for m in bk["members"]] and all(numbers(x[1]) and abs(numbers(x[1])[0] - m["w"]) < 0.06 for x, m in zip(rows, bk["members"])) and shown(total) in numbers(said))
                check(ok, "%s: %s on %s, a week %s, a year %s; %d countries of its %d currencies coloured; weight by weight the members come to %+.2f%% for the dollar over a month" % (
                    s["title"][:44], s["last"], s["date"], s["chg"]["W"], s["chg"]["Y"], v["coloured"], len(bk["members"]), total))
                if sid == "DTWEXBGS":
                    shot("4-fed-broad-on-the-map")
            fl = page.evaluate(FILLS)
            say("the map with the emerging index on it: %s" % fl)
            page.select_option("#dm-idx-more", "TWEXMTHY")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            check(v["coloured"] == 10 and "what it was made of" in v["mapTitle"] and "20.8%" in v["labels"] and any("of the index" in x for x in v["legend"]), "an ended index (the G-10 of 1971-1998) is drawn by weight: %d countries, Germany %s" % (v["coloured"], "20.8%"))
            page.select_option("#dm-idx-more", "RBUSBIS")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            note = page.evaluate("() => document.querySelector('#dm-idx .dm-fine').innerText")
            check(v["coloured"] == 0 and "BIS weighs 64 economies" in note and J("J.fmtQuote(a)", series["RBUSBIS"]["last"]) in page.evaluate("() => document.querySelector('.dm-ix').innerText"),
                  "a series with no basket (the BIS real broad rate) shows its reading and says why nothing is drawn")
            n_opts = page.evaluate("() => document.querySelectorAll('#dm-idx-more option').length")
            check(n_opts == CARDS, "every one of his %d series can be chosen for the map" % n_opts)
            if not REHEARSAL:
                # the cards' own arithmetic, asked of his desk's own code in the page, against the engine's figures on the map
                agree, off = [], []
                for sid in ("calc:dxy", "DEXJPUS", "DEXUSEU", "DTWEXBGS", "DTWEXAFEGS", "DTWEXEMEGS", "TWEXBGSMTH", "RTWEXBGS", "TWEXBGSANL", "RBUSBIS", "CCRETT01USQ661N", "DTWEXM", "TWEXMTHY", "RTWVDCA684NMFRBDAL",
                            "flows:ecb-dollar/AUX_EURUSD", "flows:ecb-dollar/FED_SWAPS", "flows:ecb-dollar/FED_CUSTODY_UST"):
                    m, s = page.evaluate(METRIC, sid), series[sid]
                    if m.get("error") or m.get("missing"):
                        off.append((sid, m))
                        continue
                    if m["asof"] != s["date"]:
                        agree.append((sid, "newer on the desk: %s against %s" % (m["asof"], s["date"])))
                        continue
                    same = abs(m["last"] - s["last"]) <= 1e-6 * max(1.0, abs(s["last"])) and all((m["changes"].get(h) is None) == (s["chg"][h] is None) and (s["chg"][h] is None or abs(m["changes"][h] - s["chg"][h]) < 1e-3) for h in "DWMQY")
                    (agree if same else off).append((sid, "same" if same else {"desk": m, "map": {"last": s["last"], "chg": s["chg"]}}))
                check(not off and sum(1 for x in agree if x[1] == "same") >= 12, "the figures on the map are his cards' own: for %d of 17 series his desk's own code gives the same last value and the same day, week, month, quarter and year changes; others: %s %s" % (
                    sum(1 for x in agree if x[1] == "same"), [x for x in agree if x[1] != "same"], off[:3]))

            r.section("5. The dollar shortage on the map")
            page.click("#dm-bar [data-layer='short']")
            page.click("#dm-bar [data-short='swaps']")
            page.wait_for_timeout(600)
            v = page.evaluate(VIEW)
            drawing = [b for b in swaps["banks"] if b["now"] > 0]
            want = sum(len(on_map(b["iso"])) for b in drawing)
            head = page.evaluate("() => document.querySelector('.dm-short-head').innerText.replace(/\\n/g, ' | ')")
            check(v["layer"] == "short" and v["coloured"] == want and J("J.fmtUsd(a)", swaps["now"]) in head and ("%d central bank" % len(drawing)) in v["mapTitle"] and len(v["labels"]) == len(drawing),
                  "swap lines, drawn now: %s at %d central banks (%s); %d countries coloured, one figure per central bank %s" % (J("J.fmtUsd(a)", swaps["now"]), len(drawing), [(b["short"], b["now"]) for b in drawing], v["coloured"], v["labels"]))
            fills = page.evaluate(FILLS)
            idle = sum(len(on_map(b["iso"])) for b in swaps["banks"] if not b["now"] > 0)
            check(fills.get("line", 0) == idle, "the central banks with a line and nothing drawn are marked apart: %d countries (%s)" % (fills.get("line", 0), fills))
            shot("5-swap-lines-now")
            page.click("#dm-bar [data-short='peak']")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            want = sum(len(on_map(b["iso"])) for b in swaps["banks"] if b["peak"]["usd"] > 0)
            top = max(swaps["banks"], key=lambda b: b["peak"]["usd"])
            check(v["coloured"] == want and J("J.fmtUsd(a)", top["peak"]["usd"]) in v["labels"], "the largest book of each central bank since 2010: %d countries; the largest, %s %s on %s" % (v["coloured"], top["bank"], J("J.fmtUsd(a)", top["peak"]["usd"]), top["peak"]["date"]))
            shot("5a-swap-lines-largest")
            page.click("#dm-bar [data-short='holders']")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            listed = [x for x in holders["rows"] if x["iso3"] in cby and x["pct_12m"] is not None]
            check(v["coloured"] == len(listed) and "Treasuries held" in v["mapTitle"] and J("J.fmtPct(a, 0)", hj["pct_12m"]) in v["labels"], "Treasuries held, change over twelve months: %d countries; Japan %s" % (v["coloured"], J("J.fmtPct(a, 0)", hj["pct_12m"])))
            shot("5b-treasuries-held")
            go("short")
            tiles = page.evaluate("() => [...document.querySelectorAll('#dm-gauges .dm-gauge')].map(e => ({ id: e.getAttribute('data-gauge'), part: e.getAttribute('data-part'), name: e.querySelector('small').innerText, value: e.querySelector('b').innerText, hot: !!e.querySelector('.dm-hot'), href: e.getAttribute('href') }))")
            ms = gauges["measures"]
            hot = []
            for mid, m in ms.items():
                if m.get("status") == "ended":
                    continue
                if m.get("part") == "backstop" and m.get("high"):
                    if m["value"] / m["high"][0] * 100 >= 10:
                        hot.append(mid)
                elif m.get("pctile") is not None and ((m.get("worse") == "higher" and m["pctile"] >= 90) or (m.get("worse") == "lower" and m["pctile"] <= 10)):
                    hot.append(mid)
            names = [t["name"].upper() for t in tiles[:3]]
            check(len(tiles) == 15 and [t["id"] for t in tiles[:3]] == gauges["ecb"] and all(t["part"] == "ecb" for t in tiles[:3]) and names == [ms[i]["label"].upper() for i in gauges["ecb"]],
                  "fifteen measures; his three ECB measures lead, under the ECB's own titles: %s" % [t["name"] for t in tiles[:3]])
            check(all(t["value"] == J("J.gfmt(a[0], a[1])", [ms[t["id"]]["unit"], ms[t["id"]]["value"]]) for t in tiles) and sorted(t["id"] for t in tiles if t["hot"]) == sorted(hot) and all("view=dollar&m=" + t["id"] in t["href"] for t in tiles),
                  "every measure prints the document's value and opens its history on the Sovereign desk; on the side a shortage shows on: %s" % sorted(hot))
            read = page.evaluate("() => document.getElementById('dm-short-read').innerText")
            check(("%d of the measures" % len(hot)) in read if hot else "None of the measures" in read, "the reading above them: %s" % read[:230])
            shot("5c-the-measures")
            page.click("#dm-short [data-fold='short']")
            page.wait_for_timeout(400)
            tb = page.evaluate("() => ({ swaps: [...document.querySelectorAll('#dm-swaps tbody tr')].map(tr => tr.innerText.replace(/\\t/g, ' | ')), holders: [...document.querySelectorAll('#dm-holders tbody tr')].map(tr => tr.innerText.replace(/\\t/g, ' | ')) })")
            b0, h0 = swaps["banks"][0], holders["rows"][0]
            check(len(tb["swaps"]) == len(swaps["banks"]) and b0["bank"] in tb["swaps"][0] and J("J.fmtUsd(a)", b0["peak"]["usd"]) in tb["swaps"][0] and len(tb["holders"]) == len(holders["rows"]) + 1 and h0["name"] in tb["holders"][0] and "{:,.1f}".format(h0["bn"]) in tb["holders"][0],
                  "the two tables open whole: %d central banks (first: %s), %d holders and their total (first: %s)" % (len(tb["swaps"]), tb["swaps"][0][:80], len(holders["rows"]), tb["holders"][0][:60]))
            page.click("#dm-holders th[data-ssort='holders:p12']")
            page.wait_for_timeout(250)
            d1 = page.evaluate("() => [...document.querySelectorAll('#dm-holders tbody tr[data-holder]')].map(tr => tr.children[4].innerText)")
            page.click("#dm-holders th[data-ssort='holders:p12']")
            page.wait_for_timeout(250)
            d2 = page.evaluate("() => [...document.querySelectorAll('#dm-holders tbody tr[data-holder]')].map(tr => tr.children[4].innerText)")
            n1 = [numbers(x)[0] for x in d1]
            check(n1 == sorted(n1, reverse=True) and d2 == d1[::-1] and len(d1) == len(holders["rows"]), "sorted both ways on a column; over twelve months the largest rise %s, the largest fall %s" % (d1[0], d1[-1]))
            page.evaluate("() => window.JHDollarMapView.bring(document.getElementById('dm-short-tables'), false)")
            shot("5d-the-two-tables")
            page.click("#dm-holders tbody tr[data-holder='CHN']")
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            check(v["layer"] == "short" and v["sheet"] == by["CNY"]["name"] and "Treasuries held" in v["mapTitle"], "a click on China in the table shows it on the map and opens its sheet (%s)" % v["sheet"])
            page.click("#dm-sheet [data-close]")

            r.section("5b. Positioning: the currency futures of his COT desk on the map")
            COT_CCY = {"099741": "EUR", "097741": "JPY", "096742": "GBP", "090741": "CAD", "092741": "CHF", "232741": "AUD", "112741": "NZD", "095741": "MXN", "102741": "BRL", "122741": "ZAR", "098662": "USD"}
            if REHEARSAL:
                cot = json.loads(fetch(BASE + "/data/cot-desk.json"))
            else:
                cot = json.loads(boto3.client("s3", region_name=REGION).get_object(Bucket=LIVE, Key="data/cot-desk.json")["Body"].read())
            fut = {}
            for m in cot["markets"]:
                if m.get("code") in COT_CCY and m.get("g") and COT_CCY[m["code"]] not in fut:
                    fut[COT_CCY[m["code"]]] = m

            def num(x):
                return isinstance(x, (int, float)) and not isinstance(x, bool)

            def drawn(who, f):
                return sum(1 for k in doc["countries"] if num(f(((fut.get(k["ccy"]) or {}).get("g") or {}).get(who) or {})))
            page.click("#dm-bar [data-layer='cot']")
            try:
                page.wait_for_selector("#dm-cot tbody tr", timeout=40000)
            except Exception:                            # noqa: BLE001
                pass
            if not page.query_selector("#dm-cot tbody tr"):
                check(False, "the Positioning layer did not draw: %s" % page.evaluate("() => (document.getElementById('dm-idx') || {}).innerText || ''")[:200])
            else:
                page.click("#dm-bar [data-cotwho='nc']")
                page.click("#dm-bar [data-cotm='pct']")
                page.wait_for_timeout(500)
                v = page.evaluate(VIEW)
                head = page.evaluate("() => document.querySelector('.dm-cot-head').innerText.replace(/\\n/g, ' | ')")
                trs = page.evaluate("() => [...document.querySelectorAll('#dm-cot tbody tr')].map(r => r.getAttribute('data-cot'))")
                jp = fut["JPY"]["g"]["nc"]
                near = set(("%+d%%" % n).replace("-", "\u2212") for n in (int(jp["pct"] // 1), int(jp["pct"] // 1) + 1))
                want = drawn("nc", lambda g: g.get("pct"))
                check(v["layer"] == "cot" and v["coloured"] == want and sorted(trs) == sorted(fut) and near & set(v["labels"]) and J("J.day(a)", cot["report_date"]) in head,
                      "the layer reads the COT desk's own document (positions of %s): %d currency futures in the table, %d countries coloured (the documents give %d), one figure a currency %s; Japan's large speculators %s%% of open interest; it says \"%s\"" % (
                          cot["report_date"], len(trs), v["coloured"], want, v["labels"], jp["pct"], head[:230]))
                shot("5b-positioning")
                page.click("#dm-bar [data-cotwho='lf']")
                page.click("#dm-bar [data-cotm='rank']")
                page.wait_for_timeout(500)
                v = page.evaluate(VIEW)
                want = drawn("lf", lambda g: (g.get("p") or {}).get("3y"))
                check(v["coloured"] == want and "hedge funds" in v["mapTitle"] and any("highest" in x for x in v["legend"]),
                      "hedge funds by three-year rank: %d countries coloured (the documents give %d); the legend runs from the lowest to the highest of three years" % (v["coloured"], want))
                pt = page.evaluate(INSIDE, "JPN")
                page.mouse.click(pt[0], pt[1])
                page.wait_for_timeout(900)
                fact = page.evaluate("() => [...document.querySelectorAll('#dm-sheet .dm-fact')].map(f => f.innerText.replace(/\\n/g, ' | ')).filter(t => /^POSITIONING|^Positioning/.test(t))")
                check(len(fact) == 1 and "COT desk" in fact[0], "Japan's sheet carries its positioning: %s" % (fact[0][:200] if fact else "MISSING"))
                page.click("#dm-sheet [data-close]")
                page.click("#dm-bar [data-cotwho='nc']")
                page.click("#dm-bar [data-cotm='pct']")
            page.click("#dm-bar [data-layer='usd']")
            page.wait_for_timeout(400)

            r.section("6. FRED on the map: every series of his desk")
            go("fred")
            f0 = page.evaluate("() => ({ fams: [...document.querySelectorAll('#dm-fred .dm-fam')].map(e => [e.querySelector('.dm-fam-h b').innerText, e.querySelectorAll('tr[data-fid]').length]), h: document.getElementById('dm-h-fred').innerText })")
            check([x[0] for x in f0["fams"]] == [x["name"] for x in fred["families"]] and ("%d SERIES IN %d FAMILIES" % (CARDS, FAMILIES)) in f0["h"].upper(), "his nine families under his own names, in his order: %s" % [x[0][:28] for x in f0["fams"]])
            shot("6-fred-on-the-map")
            for i, n in enumerate(f0["fams"]):
                if n[1] == 0:
                    page.click("#dm-fred [data-ffold='%d']" % i)
            page.wait_for_timeout(500)
            rows = page.evaluate("() => [...document.querySelectorAll('#dm-fred tr[data-fid]')].map(tr => ({ id: tr.getAttribute('data-fid'), title: tr.querySelector('[data-card]').innerText, last: tr.children[1].innerText, chg: [...tr.querySelectorAll('td[data-h]')].map(td => td.innerText), onmap: !!tr.querySelector('[data-onmap]') }))")
            bad = []
            for x in rows:
                s = series[x["id"]]
                want = [None if s["chg"][h] is None else shown(s["chg"][h]) for h in "WMQY"]
                got = [(numbers(t) or [None])[0] for t in x["chg"]]
                if x["title"] != s["title"] or got != want or x["onmap"] != bool(s.get("basket") or s.get("ccy")):
                    bad.append((x["id"], got, want))
            check(len(rows) == CARDS and [x["id"] for x in rows] == [i for fam in fred["families"] for i in fam["ids"]] and not bad,
                  "all %d series are there with his card titles and the document's week, month, quarter and year; %d can be drawn on the map; wrong: %s" % (len(rows), sum(1 for x in rows if x["onmap"]), bad[:3]))
            page.click("#dm-fred [data-fam='0'] th[data-fsort='Y']")
            page.wait_for_timeout(250)
            a1 = page.evaluate("() => [...document.querySelectorAll(\"#dm-fred [data-fam='0'] tr[data-fid]\")].map(tr => tr.getAttribute('data-fid'))")
            page.click("#dm-fred [data-fam='0'] th[data-fsort='Y']")
            page.wait_for_timeout(250)
            a2 = page.evaluate("() => [...document.querySelectorAll(\"#dm-fred [data-fam='0'] tr[data-fid]\")].map(tr => tr.getAttribute('data-fid'))")
            ys = [series[i]["chg"]["Y"] for i in a1]
            check(ys == sorted(ys, reverse=True) and a2 == a1[::-1], "a family sorts both ways on a column: by the year's change %s" % a1)
            page.click("#dm-fred tr[data-fid='RTWEXBGS'] [data-onmap]")
            try:                                # the page glides back up to the map
                page.wait_for_function("() => document.getElementById('macro-body').scrollTop < 400", timeout=8000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            ix = page.evaluate("() => document.querySelector('.dm-ix').getAttribute('data-ix')")
            check(v["layer"] == "idx" and ix == "RTWEXBGS" and v["scroll"][0] < 400 and series["RTWEXBGS"]["title"] in v["mapTitle"], "\"On the map\" beside the real broad index draws it: %s" % v["mapTitle"][:90])
            go("fred")
            page.click("#dm-fred tr[data-fid='DEXJPUS'] [data-card]")
            page.wait_for_timeout(1500)
            card = page.evaluate("() => { const e = window.JHDollarMapView.cardOf('DEXJPUS'), mb = document.getElementById('macro-body'), r = e.getBoundingClientRect(), m = mb.getBoundingClientRect(); return [e.getAttribute('data-symbol'), e.classList.contains('dw-flash'), Math.round(r.top - m.top), mb.clientHeight, e.querySelector('.mi-title').innerText]; }")
            check(card[1] and 0 <= card[2] < card[3] and card[4] == series["DEXJPUS"]["title"], "a click on a series' title jumps to its card on his desk and marks it: %s (%s), %d px down his scroll box" % (card[4], card[0], card[2]))
            shot("6a-jumped-to-his-card")

            r.section("7. His desk redraws, is searched, the map is hidden: nothing breaks")
            page.evaluate("() => { document.getElementById('macro-body').scrollTop = 4200; }")
            page.wait_for_timeout(300)
            before = page.evaluate("() => document.getElementById('macro-body').scrollTop")
            page.evaluate("() => MacroData.renderCatalog()")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            check(v["first"] == "dw-view" and v["views"] == 1 and v["families"] == FAMILIES and v["cards"] == CARDS and abs(v["scroll"][0] - before) <= 2 and v["coloured"] is not None,
                  "his desk redraws its cards: the map is still first, once, and he is where he was (%s -> %s)" % (before, v["scroll"][0]))
            page.fill("#macro-search-input", "euro")
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            check(v["hidden"] and v["at"] == "indexes", "typing in his search box folds the map away, so the results are where he looks")
            page.fill("#macro-search-input", "")
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            check(not v["hidden"] and v["first"] == "dw-view" and v["families"] == FAMILIES, "clearing the search brings the map and his %d families back" % v["families"])
            page.click("#dw-tabs [data-dwhide]")
            page.wait_for_timeout(400)
            v = page.evaluate(VIEW)
            check(v["hidden"] and v["deskTop"] < 60 and v["nav"][4][1] == "Show the map", "\"Hide the map\" leaves his desk alone at the top (his first family %d px down)" % v["deskTop"])
            page.goto(BASE + "/dollar-indexes.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-tabs[data-ready='1']", timeout=60000)
            page.wait_for_timeout(900)
            v = page.evaluate(VIEW)
            check(v["hidden"] and v["cards"] == CARDS, "and that choice is kept when the page is opened again")
            page.click("#dw-tabs [data-dwhide]")
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            check(not v["hidden"] and v["scroll"][0] == 0 and v["coloured"], "\"Show the map\" brings it back on top")
            page.goto(BASE + "/dollar-indexes.html?view=indexes&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-view[data-drawn='1']", timeout=60000)
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            check(abs(v["scroll"][0] - (v["deskTop"] - 8)) <= 3 and not v["hidden"], "an old link to his tab (?view=indexes) lands on his indexes, the map above them")
            check(errs == [], "no script error on the page through all of it: %s" % errs[:3])
            ctx.close()

            r.section("8. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            page.goto(BASE + "/dollar-indexes.html?view=map&c=BRA&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#dw-view[data-drawn='1']", timeout=60000)
            page.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
            page.wait_for_timeout(1500)
            ph = page.evaluate(VIEW)
            mapw = page.evaluate("() => Math.round(document.querySelector('#dm-map svg').getBoundingClientRect().width)")
            tables = page.evaluate("() => [...document.querySelectorAll('#dw-view table')].map(t => { const x = t.closest('.dm-x'); return x ? getComputedStyle(x).overflowX : null; })")
            check(ph["wide"] <= 0 and mapw > 300 and ph["sheet"] == by["BRL"]["name"] and ph["first"] == "dw-view" and ph["navH"] < 70 and tables and all(t == "auto" for t in tables),
                  "390 px: the link ?view=map&c=BRA opens the map with the %s; nothing is wider than the screen (%d px), the map is %d px, the bar one row (%d px), %d tables each in its own scroll box" % (ph["sheet"], ph["wide"], mapw, ph["navH"], len(tables)))
            page.evaluate("() => window.JHDollarMapView.setView('map', false)")
            shot("8-phone-map")
            page.evaluate("() => window.JHDollarMapView.setView('short', false)")
            shot("8a-phone-shortage")
            page.locator("#dw-tabs [data-dwgo='indexes']").scroll_into_view_if_needed()
            page.click("#dw-tabs [data-dwgo='indexes']")
            page.wait_for_timeout(1300)
            p2 = page.evaluate(VIEW)
            check(abs(p2["scroll"][0] - (p2["deskTop"] - 8)) <= 3 and p2["cards"] == CARDS and p2["catWidth"] >= 340 and perrs == [], "one tap on \"Dollar indexes\" and his cards are there, as wide as the phone (%s px); errors %s" % (p2["catWidth"], perrs[:2]))
            shot("8b-phone-his-indexes")
            ctx.close()

            r.section("9. chart.html: the Dollar button opens the same page")
            if REHEARSAL:
                raise SystemExit("rehearsal: sections 1-8 done, %d failed%s" % (len(fails), "".join("\n   " + str(f)[:400] for f in fails)))
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-usd", timeout=45000, state="attached")
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate("() => { const all = [...document.querySelectorAll('button.wsdesk')]; const b = document.getElementById('btn-usd'); return { ids: all.map(x => x.id), label: b.querySelector('.l').textContent }; }")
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
            fv = {}
            try:
                frame = None
                for _ in range(60):             # the overlay's frame takes a moment to carry its address
                    frame = next((f for f in page.frames if "dollar-indexes.html" in (f.url or "")), None)
                    if frame:
                        break
                    page.wait_for_timeout(500)
                if not frame:
                    raise RuntimeError("no frame of the overlay carries the Dollar desk's address: %s" % [f.url for f in page.frames][:6])
                frame.wait_for_selector("#dw-view[data-drawn='1']", timeout=60000)
                frame.wait_for_selector("#dm-map svg .dm-land", timeout=30000)
                page.wait_for_timeout(1800)
                fv = frame.evaluate(VIEW)
            except Exception as exc:            # noqa: BLE001
                say("the desk inside the chart was not read: %s %s" % (type(exc).__name__, str(exc)[:200]))
            check("dollar-indexes.html" in (src2 or "") and fv.get("first") == "dw-view" and not fv.get("hidden", True) and fv.get("coloured") == c["countries_with_a_quote"] and fv.get("scroll", [1])[0] == 0,
                  "the click opens the Dollar desk inside the chart on the map: %s, %s countries coloured" % (src2, fv.get("coloured")))
            check(fv.get("cards") == CARDS and fv.get("families") == FAMILIES and (fv.get("deskTop") or 0) > (fv.get("mapBottom") or 1e9) and [x[0] for x in fv.get("layers") or []] == ["usd", "gold", "idx", "short", "cot"],
                  "with his %s series in %s families under it, and the five layers on the map" % (fv.get("cards"), fv.get("families")))
            shots["9-in-the-chart"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), as_of=doc["as_of"]["currencies"], version=doc["version"], cards=fred.get("cards"), currencies=c["currencies"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the Dollar icon opens on the map with his indexes under it on one page; the dollar indexes, the dollar shortage and every FRED series of his desk are on the map")


if __name__ == "__main__":
    main()
