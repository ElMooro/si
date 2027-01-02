#!/usr/bin/env python3
"""ops 7268 - read only, re-runnable: the twenty-three plumbing gauges at the top of the live Plumbing page, in a real browser.

Khalid, 2026-12-06: "now put a chart for every single metric at the top of the page dating back as far as that metric
goes and also put a chart that combines all of them and improve the visual that sum up all of them. also i think you
should add DXY, and ice bank of america semi worst from fred , also btp bund", then "also add united states repo rate,
overnight spike signal stress and 4 week treasury secondary market a huge spide signal stress , german 10 year minus
italian 10 year, Claims on euro-area residents in foreign currency".

Opens https://justhodl.ai/plumbing.html as a signed-in visitor would see it and checks, against the engine's own
document in the bucket: the block sits at the top of the page, above the glance and the composite; today's four counts
and one cell for each gauge; a chart for every one of the twenty-three gauges, each from its first reading, with the
document's figure and level, and the reading under the pointer; all gauges together month by month, its two views and
its rows, and the month under the pointer; a click opens a gauge in full; the page's own parts and every section
number are as they were; nothing runs off the side at 1440 px or on a phone. Screenshots travel in the report.
Nothing is written; no engine is run.
"""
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
NAME = "ops_7268_plumbing_gauges_23_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
NEW = ("repo_spike", "bill4w", "dxy", "ig_ytw", "hy_ytw", "ccc_ytw", "eurohy_ytw", "em_ytw", "btp_bund", "fx_claims")
LOOK = """() => { const H = '#plumbing-gauges', q = s => document.querySelector(s), all = s => [...document.querySelectorAll(s)], n = s => document.querySelectorAll(s).length,
    t = e => e ? e.innerText.replace(/\\s+/g, ' ').trim() : null, host = q(H), comp = q('#composite'), layers = q('.layers'), glance = q('[data-glance="plumbing"]'), h1 = q('.container h1');
  const order = (a, b) => !!a && !!b && !!(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING), top = e => e ? Math.round(e.getBoundingClientRect().top + window.scrollY) : null;
  return { host: !!host, atTop: order(h1, host) && order(host, glance) && order(host, comp) && order(host, layers), tops: { block: top(host), glance: top(glance), composite: top(comp), cards: top(q(H + ' .pg-tiles')), mix: top(q(H + ' [data-pg-anchor=mix]')) },
    status: t(q(H + ' [data-pg-status]')), stats: all(H + ' .pg-stat').map(e => [e.dataset.level, e.querySelector('b').textContent]), cells: all(H + ' .pg-cell').map(e => [e.dataset.pgGauge, e.dataset.level, e.title]),
    cards: all(H + ' .pg-tile').map(e => ({ id: e.dataset.pgGauge, level: e.dataset.level, on: e.getAttribute('aria-pressed'), text: t(e), line: e.querySelectorAll('svg.pg-mini path.pg-mline').length,
      bands: e.querySelectorAll('svg.pg-mini rect.pg-mband').length, since: (e.querySelector('svg.pg-mini text.pg-mt') || {}).textContent, read: t(e.querySelector('[data-pg-mread]')), w: Math.round(e.getBoundingClientRect().width) })),
    mix: { plot: n(H + ' svg.pg-mtop'), bars: n(H + ' svg.pg-mtop rect.pg-mixbar'), bands: n(H + ' svg.pg-mtop rect.pg-mixband'), few: n(H + ' svg.pg-mtop rect.pg-mixfew'), have: n(H + ' svg.pg-mtop path.pg-mixhave'),
      rows: all(H + ' .pg-hrow').map(e => e.dataset.pgRow), red: n(H + ' .pg-hrow rect[fill="#c81e4a"]'), bright: n(H + ' .pg-hrow rect[fill="rgb(150,200,255)"]'), read: t(q(H + ' [data-pg-mixread]')),
      mode: all(H + ' [data-pg-mixmode][aria-pressed=true]').map(b => b.dataset.pgMixmode), heat: all(H + ' [data-pg-heat][aria-pressed=true]').map(b => b.dataset.pgHeat), cross: (q(H + ' [data-pg-mcx]') || { style: {} }).style.display,
      labelOn: all(H + ' .pg-hl[aria-pressed=true]').map(b => b.dataset.pgGauge) },
    open: (q(H + ' .pg-detail') || { dataset: {} }).dataset.pgDetail || null, name: t(q(H + ' .pg-dn')), detailTop: q(H + ' .pg-detail') ? Math.round(q(H + ' .pg-detail').getBoundingClientRect().top) : null,
    line: n(H + ' .pg-chart path.pg-line'), level: n(H + ' .pg-chart path.pg-level'), normal: n(H + ' .pg-chart path.pg-normal'),
    bands: n(H + ' .pg-chart rect.pg-band'), fills: n(H + ' .pg-chart polygon.pg-bandfill'), strip: n(H + ' .pg-chart rect.pg-alarm'),
    labels: all(H + ' .pg-chart text.pg-ep').map(e => e.textContent), axis: all(H + ' .pg-chart text.pg-ax').map(e => e.textContent).slice(0, 9),
    read: t(q(H + ' [data-pg-read]')), range: all(H + ' [data-pg-range][aria-pressed=true]').map(b => b.innerText.trim()),
    episodes: n(H + ' table.pg-episodes tbody tr'), alarms: n(H + ' table.pg-alarms tbody tr'), notes: n(H + ' .pg-notes li'),
    badges: all('.jh-secbadge').map(b => (b.dataset.for || '') + '=' + b.textContent).slice(0, 40), inBlock: all(H + ' .jh-secbadge').map(b => b.textContent),
    composite: t(q('#compLabel')), score: t(q('#compScore')), layerCards: n('.layers .layer'), glance: !!glance && glance.children.length, jed: !!q('[data-jed="plumbing"]'),
    gate: document.documentElement.classList.contains('jh-landing-on'), scrollY: Math.round(window.scrollY),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, frame: (() => { const f = q(H + ' [data-pg-frame]'); return f ? [f.scrollWidth, f.clientWidth] : null; })() }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def day(iso):
    y, m, d = iso.split("-")
    return "%s %d, %s" % (MON[int(m) - 1], int(d), y)


def group(v, places):
    return format(abs(v), ",.%df" % places)


def fmt(v, g, signed=False):
    """The figure as the page writes it (half away from zero, as the browser rounds)."""
    from decimal import Decimal, ROUND_HALF_UP
    q = Decimal(repr(v)).quantize(Decimal(1).scaleb(-g["places"]), rounding=ROUND_HALF_UP)
    body = format(abs(q), ",.%df" % g["places"])
    neg = "−" if v < 0 else ("+" if signed and v > 0 else "")
    return {"$bn": neg + "$" + body + "bn", "EUR bn": neg + "\u20ac" + body + "bn", "bp": neg + body + " bp", "x": neg + body + "\u00d7", "%": neg + body + "%",
            "net %": ("+" if v > 0 else neg) + body + "%"}.get(g["unit"], neg + body)


def month(ym):
    return "%s %s" % (MON[int(ym[5:7]) - 1], ym[:4])


def days_apart(a, b):
    from datetime import date
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7268 - the twenty-three plumbing gauges at the top of the live Plumbing page (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/plumbing-gauges.json")["Body"].read())
        G = {g["id"]: g for g in doc["gauges"]}
        h, c = doc["headline"], doc.get("combined") or {}
        r.log("the engine's document: %d gauges, generated %s, engine %s, contract %s; counts %s; above normal %s; late %s" % (
            doc["n"], doc["generated_at"], doc.get("version"), doc.get("contract"), json.dumps(h["counts"]), [(a["id"], a["level"]) for a in h["above_normal"]], h["late"]))
        if not check(doc.get("contract") == "plumbing-gauges.v2" and doc["n"] == 23 and all(k in G for k in NEW) and c.get("months"), "the bucket holds the document with twenty-three gauges and the combined view"):
            return

        r.section("1. the site serves the changed page, the new script and the document")
        want = {"/plumbing.html": ['<section id="plumbing-gauges" data-plumbing-gauges data-jh-sec="1.11"', "jh-plumbing-gauges.js?v=", 'id="composite"', 'data-jed="plumbing"'],
                "/jh-plumbing-gauges.js": ["JHPlumbingGauges", "data-pg-mini", "data-pg-mixfig", "Every gauge, its whole record", "pg-wrap", "pg-y5"],
                "/data/plumbing-gauges.json": ['"contract":"plumbing-gauges.v2"', '"repo_spike"', '"combined"', '"generated_at":"%s"' % doc["generated_at"]]}
        served, lacking, pages = {}, {}, {}
        for _ in range(14):
            served, lacking = {}, {}
            for path, needles in want.items():
                try:
                    text = fetch("%s%s?t=%d" % (BASE, path, time.time() * 1000))
                    pages[path] = text
                    lacking[path] = [n for n in needles if n not in text]
                    served[path] = not lacking[path]
                except Exception as e:  # noqa: BLE001
                    served[path], lacking[path] = False, [type(e).__name__]
            if all(served.values()):
                break
            time.sleep(15)
        for path, ok in served.items():
            check(ok, "%s carries the change%s" % (path, "" if ok else " - not found in it: %s" % lacking.get(path)))
        if fails:
            return
        html = pages["/plumbing.html"]
        check(html.index('<section id="plumbing-gauges"') < html.index('data-glance="plumbing"') < html.index('id="composite"'), "in the page as served the block comes before the glance and the composite")
        try:
            req = urllib.request.Request("%s/data/plumbing-gauges.json?t=%d" % (BASE, time.time() * 1000), headers={"User-Agent": UA, "Accept-Encoding": "gzip, br"})
            with urllib.request.urlopen(req, timeout=40) as resp:
                wire = resp.read()
                r.log("the document over the wire: %s bytes, content-encoding %s (%s bytes unpacked)" % (format(len(wire), ","), resp.headers.get("Content-Encoding"), format(len(pages["/data/plumbing-gauges.json"].encode("utf-8")), ",")))
        except Exception as e:  # noqa: BLE001
            r.log("the document's size over the wire was not read: %s" % type(e).__name__)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001      a navigation in flight: look again
                        page.wait_for_timeout(800)
                return {}

            def snap(page, name, sel=None, quality=58, offset=0):
                if sel:
                    page.evaluate("([s, o]) => { const e = document.querySelector(s); window.scrollTo(0, e.getBoundingClientRect().top + window.scrollY - o); }", [sel, offset])
                    page.wait_for_timeout(450)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def press(page, sel, wait=500):
                page.evaluate("(s) => document.querySelector(s).click()", sel)
                page.wait_for_timeout(wait)

            r.section("2. the block at the top of the page: today, and a chart for every gauge")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/plumbing.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(3000)
            seen = {}
            for _ in range(40):
                seen = look(page)
                if len(seen.get("cards") or []) == doc["n"] and seen.get("line") and (seen.get("composite") or "—") != "—":
                    break
                page.wait_for_timeout(700)
            snap(page, "01-top-of-the-page")
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            tops = seen.get("tops") or {}
            check(seen.get("host") and seen.get("atTop"), "the block sits at the top: after the page's heading, before the glance, the composite and its layers (it starts %s px down the page; its charts at %s px; the glance at %s px, the composite at %s px)" % (
                tops.get("block"), tops.get("cards"), tops.get("glance"), tops.get("composite")))
            check((tops.get("cards") or 9999) < 900, "the first row of charts is on the first screen of a 1440 x 900 window (%s px down)" % tops.get("cards"))
            counts = h["counts"]
            check(seen.get("stats") == [[k, str(counts[k])] for k in ("extreme", "high", "elevated", "normal")], "today's four counts are the document's: %s" % seen.get("stats"))
            cells = seen.get("cells") or []
            rank = {"extreme": 3, "high": 2, "elevated": 1, "normal": 0}
            check(len(cells) == 23 and sorted(x[0] for x in cells) == sorted(G) and all(G[x[0]]["now"]["level"] == x[1] and x[2].startswith(G[x[0]]["short"] + ": ") for x in cells)
                  and [rank[x[1]] for x in cells] == sorted((rank[x[1]] for x in cells), reverse=True), "one cell for each of the 23 gauges, the most strained first, each naming its gauge: %s ..." % [x[2] for x in cells[:3]])
            wrong = []
            for t in seen.get("cards") or []:
                g = G.get(t["id"])
                figure = fmt(g["now"]["value"], g, bool(g.get("signed"))) if g else None
                inside = sum(1 for e in doc["episodes"] if e["to"] >= g["first"] and e["from"] <= g["last"]) if g else None
                if not g or t["level"] != g["now"]["level"] or figure not in t["text"] or g["short"].lower() not in t["text"].lower() or day(g["now"]["date"]) not in t["text"] or t["line"] != 1 or t["since"] != month(g["first"]) or t["bands"] != inside:
                    wrong.append((t["id"], figure, t.get("since"), t.get("bands"), t["text"][:90]))
                r.log("    %-14s %-9s since %-8s %s" % (t["id"], t["level"], t.get("since"), t["text"][:170]))
            order = [gid for grp in doc["groups"] for gid in grp["gauges"]]
            check(len(seen.get("cards") or []) == 23 and not wrong and [t["id"] for t in seen["cards"]] == order,
                  "23 charts, one for every gauge, each from its first reading, with the document's figure, level and date and its named stresses shaded%s" % ("" if not wrong else " - differing: %s" % wrong[:4]))
            firsts = sorted((g["first"], g["id"]) for g in doc["gauges"])
            r.log("each chart starts at its gauge's first reading: oldest %s (%s), newest start %s (%s)" % (firsts[0][0], firsts[0][1], firsts[-1][0], firsts[-1][1]))
            check(all(any(t["id"] == k for t in seen["cards"]) for k in NEW), "the ten gauges asked for today each have their chart: %s" % ", ".join(G[k]["short"] for k in NEW))
            above = h["above_normal"]
            lead = "%d of %d gauges stand above their normal" % (len(above), doc["n"]) if above else "All %d gauges stand at their normal" % doc["n"]
            check(lead in (seen.get("status") or "") and all(a["name"] in seen["status"] for a in above), "the status line: %s" % (seen.get("status") or "")[:420])
            snap(page, "02-every-gauge-first-rows", "#plumbing-gauges [data-pg-anchor=top]", offset=10)
            page.evaluate("() => window.scrollBy(0, 840)")
            page.wait_for_timeout(350)
            snap(page, "03-every-gauge-next-rows")
            page.evaluate("() => window.scrollBy(0, 840)")
            page.wait_for_timeout(350)
            snap(page, "04-every-gauge-last-rows")

            r.section("3. pointing at a chart reads a date")
            repo = G["repo_spike"]
            i = repo["dates"].index("2019-09-17")
            page.evaluate("() => document.querySelector('#plumbing-gauges svg[data-pg-mini=repo_spike]').scrollIntoView({ block: 'center' })")
            page.wait_for_timeout(400)
            box = page.evaluate("() => { const b = document.querySelector('#plumbing-gauges svg[data-pg-mini=repo_spike]').getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }")
            x = box[0] + (5 + i / (repo["n"] - 1.0) * (360 - 5 - 7)) / 360.0 * box[2]
            page.mouse.move(x, box[1] + box[3] * 0.4)
            page.wait_for_timeout(300)
            read = next((t["read"] for t in look(page).get("cards") or [] if t["id"] == "repo_spike"), "") or ""
            got = re.match(r"([A-Z][a-z]{2}) (\d{1,2}), (\d{4})", read)
            when = "%s-%02d-%02d" % (got.group(3), MON.index(got.group(1)) + 1, int(got.group(2))) if got else None
            check(when is not None and when in repo["dates"] and days_apart(when, "2019-09-17") <= 45 and fmt(repo["values"][repo["dates"].index(when)], repo, True) in read,
                  "pointing at September 2019 on the repo-rate chart reads a day of that autumn with its figure: %s" % read)
            snap(page, "05-pointing-at-a-chart")
            page.mouse.move(5, 5)
            page.wait_for_timeout(250)
            back = next((t["read"] for t in look(page).get("cards") or [] if t["id"] == "repo_spike"), "") or ""
            check(day(repo["now"]["date"]) in back, "moving away puts the newest reading back: %s" % back)

            r.section("4. all gauges together")
            m = look(page).get("mix") or {}
            months = c["months"]
            bars = sum(1 for k in ("elevated", "high", "extreme") for v in c[k] if v)
            check(m.get("plot") == 1 and m.get("bars") == bars and m.get("have") == 1 and m.get("mode") == ["count"] and m.get("heat") == ["level"],
                  "one chart of all gauges: %s bars for the months with a gauge above normal (%s by the document), %s named stretches shaded, the line of gauges with a record" % (m.get("bars"), bars, m.get("bands")))
            check(m.get("rows") == order, "under it, one row for each of the 23 gauges in the order of the charts")
            now_i = len(months) - 1
            lead = "%s · %d of %d gauges with a record above normal" % (month(months[now_i]), c["elevated"][now_i] + c["high"][now_i] + c["extreme"][now_i], c["have"][now_i])
            check((m.get("read") or "").startswith(lead), "its line reads the newest month: %s" % (m.get("read") or "")[:260])
            snap(page, "06-all-gauges-together", "#plumbing-gauges [data-pg-anchor=mix]", offset=10)
            k = months.index("2008-10")
            box = page.evaluate("() => { const b = document.querySelector('#plumbing-gauges svg.pg-mtop').getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }")
            page.mouse.move(box[0] + (k + 0.5) / len(months) * box[2], box[1] + box[3] * 0.5)
            page.wait_for_timeout(300)
            m = look(page).get("mix") or {}
            lead = "Oct 2008 · %d of %d gauges with a record above normal" % (c["elevated"][k] + c["high"][k] + c["extreme"][k], c["have"][k])
            check((m.get("read") or "").startswith(lead) and "Lehman" in (m.get("read") or "") and m.get("cross") == "block", "pointing at October 2008 reads that month across the bars and every row: %s" % (m.get("read") or "")[:420])
            snap(page, "07-october-2008")
            page.mouse.move(5, 5)
            press(page, "#plumbing-gauges [data-pg-mixmode=share]")
            m = look(page).get("mix") or {}
            check(m.get("mode") == ["share"] and m.get("few") == 1 and m.get("have") == 0 and m.get("plot") == 1, "Share of gauges redraws the bars as a share and draws none before five gauges had a record")
            press(page, "#plumbing-gauges [data-pg-heat=rank]")
            m = look(page).get("mix") or {}
            check(m.get("heat") == ["rank"] and m.get("mode") == ["share"] and m.get("red") == 0 and m.get("bright", 0) > 20 and len(m.get("rows") or []) == 23, "Place in its own record recolours every row by where the gauge stood in its own record")
            snap(page, "08-share-and-place-in-record", "#plumbing-gauges [data-pg-anchor=mix]", offset=10)
            press(page, "#plumbing-gauges [data-pg-mixmode=count]")
            press(page, "#plumbing-gauges [data-pg-heat=level]")
            m = look(page).get("mix") or {}
            check(m.get("mode") == ["count"] and m.get("heat") == ["level"] and m.get("bars") == bars and m.get("red", 0) > 5, "both switches go back")

            r.section("5. a click opens a gauge in full")
            first = above[0]["id"] if above else doc["gauges"][0]["id"]
            s = look(page)
            check(s.get("open") == first and s.get("name") == G[first]["name"], "it opens on the gauge furthest above its normal: %s" % s.get("name"))
            press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=repo_spike]", wait=1400)
            s = look(page)
            g = G["repo_spike"]
            runs = sum(1 for j, v in enumerate(g["grade"]) if v and (j == 0 or g["grade"][j - 1] != v))
            inside = sum(1 for e in doc["episodes"] if e["to"] >= g["first"] and e["from"] <= g["last"])
            check(s.get("open") == "repo_spike" and s.get("name") == g["name"] and [t["on"] for t in s["cards"] if t["id"] == "repo_spike"] == ["true"] and (s.get("mix") or {}).get("labelOn") == ["repo_spike"],
                  "a click on the repo-rate chart opens it: %s" % s.get("name"))
            check(s.get("detailTop") is not None and -40 <= s["detailTop"] <= 500, "and the page moves to it (it stands %s px from the top of the window)" % s.get("detailTop"))
            check(s.get("line") == 1 and s.get("bands") == inside and s.get("strip") == runs and s.get("range") == ["All"],
                  "its whole record is drawn: the line, %s named stretches shaded (%s fall inside its record), the alarm strip in %s pieces (%s by the document); labels %s" % (s.get("bands"), inside, s.get("strip"), runs, s.get("labels")))
            newest = "%s · %s %s" % (day(g["last"]), g["short"].lower(), fmt(g["now"]["value"], g, True))
            check((s.get("read") or "").startswith(newest), "the line under the chart starts on the newest reading: %s" % s.get("read"))
            check(s.get("episodes") == len(g["episodes"]) and s.get("alarms") == min(8, len(g["alarms"])) and s.get("notes") == len(doc["notes"]),
                  "its named stresses (%s rows), its stretches above normal (%s shown of %s) and the notes (%s)" % (s.get("episodes"), s.get("alarms"), len(g["alarms"]), s.get("notes")))
            snap(page, "09-the-repo-rate-in-full", "#plumbing-gauges .pg-detail", offset=10)
            press(page, "#plumbing-gauges [data-pg-range='5y']")
            s = look(page)
            check(s.get("range") == ["5 years"] and s.get("open") == "repo_spike" and s.get("line") == 1, "five years redraws the same gauge: axis %s" % s.get("axis"))
            press(page, "#plumbing-gauges [data-pg-range='all']")
            for gid, shot in (("dxy", "10-the-dollar-index"), ("btp_bund", "11-btp-bund"), ("bill4w", "12-the-four-week-bill"), ("fx_claims", "13-eurosystem-claims"), ("hy_ytw", "14-high-yield-yield-to-worst")):
                press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=%s]" % gid, wait=1300)
                s = look(page)
                gg = G[gid]
                check(s.get("open") == gid and s.get("line") == 1 and s.get("episodes") == len(gg["episodes"]) and (s.get("read") or "").startswith(day(gg["last"])),
                      "%s opens: %s" % (gg["short"], (s.get("read") or "")[:200]))
                snap(page, shot, "#plumbing-gauges .pg-detail", offset=10)
            press(page, "#plumbing-gauges .pg-cell[data-pg-gauge=rde]", wait=1300)
            s = look(page)
            check(s.get("open") == "rde" and s.get("fills") == 2, "a cell of today's strip opens its gauge: %s" % s.get("name"))
            press(page, "#plumbing-gauges .pg-hl[data-pg-gauge=curve_fit]", wait=1300)
            s = look(page)
            check(s.get("open") == "curve_fit" and s.get("level") == 1 and s.get("normal") == 1 and s.get("bands") == 14, "a row's name in the combined chart opens its gauge: %s" % s.get("name"))
            if above:
                press(page, "#plumbing-gauges [data-pg-status] [data-pg-gauge='%s']" % above[-1]["id"], wait=1300)
                check(look(page).get("open") == above[-1]["id"], "a name in the status line opens that gauge: %s" % above[-1]["name"])
            press(page, "#plumbing-gauges [data-pg-jump=top]", wait=1500)
            s = look(page)
            check(abs((s.get("scrollY") or 0) - (s.get("tops") or {}).get("cards", 99999)) < 260, "↑ every gauge goes back up to the charts (window at %s px; the charts start at %s px)" % (s.get("scrollY"), (s.get("tops") or {}).get("cards")))

            r.section("6. the page's own parts, the section numbers, a phone")
            s = look(page)
            check((s.get("composite") or "—") != "—" and (s.get("score") or "—") != "—" and s.get("layerCards", 0) >= 4 and s.get("glance") and s.get("jed"),
                  "the composite (%s, %s), its %s layers, the glance and the engine-data block are as they were" % (s.get("composite"), s.get("score"), s.get("layerCards")))
            for _ in range(12):                                   # the numbering redraws a moment after the page does
                if any(x.startswith("plumbing-gauges=") for x in (s.get("badges") or [])):
                    break
                page.wait_for_timeout(500)
                s = look(page)
            r.log("section badges on the page: %s" % s.get("badges"))
            reg = json.loads((ROOT / "config" / "section-registry.json").read_text(encoding="utf-8"))["pages"]["plumbing"]["sections"]
            numbers = {}
            for sec in reg:
                numbers[sec.get("id")] = "§" + str(sec["n"])
                for sub in sec.get("sub") or []:
                    numbers[sub.get("id")] = "§" + str(sub["n"])
            got = dict(b.split("=", 1) for b in (s.get("badges") or []) if "=" in b)
            named = {k2: got[k2] for k2 in ("composite", "conceptMap", "alertsHost", "eurodollar-context", "engine-data", "plumbing-gauges") if k2 in got}
            check(all(k2 in named for k2 in ("composite", "engine-data", "plumbing-gauges")) and all(numbers.get(k2) == v for k2, v in named.items()) and named.get("composite") == "§1.1" and named.get("plumbing-gauges") == "§1.11",
                  "no address moved: each registered section carries its number, and the block keeps its own (%s)" % named)
            check(s.get("inBlock") == ["\u00a71.11"], "the block carries one section number, its own: %s" % s.get("inBlock"))
            check(s.get("wide", 1) <= 1, "nothing runs off the side at 1440 (page overflow %s px)" % s.get("wide"))
            check(not errs, "no script error on the page%s" % ("" if not errs else ": %s" % errs[:3]))
            ctx.close()

            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2, is_mobile=True, has_touch=True)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/plumbing.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(3000)
            for _ in range(40):
                s = look(page)
                if len(s.get("cards") or []) == doc["n"] and s.get("line"):
                    break
                page.wait_for_timeout(700)
            snap(page, "15-phone-top", quality=52)
            check(len(s.get("cards") or []) == 23 and s.get("wide", 1) <= 1 and (s.get("mix") or {}).get("plot") == 1 and len((s.get("mix") or {}).get("rows") or []) == 23 and s.get("frame") and s["frame"][0] > s["frame"][1],
                  "on a phone's width the 23 charts (each %s px wide), the combined chart with its 23 rows and the open gauge are drawn and nothing runs off the side (page overflow %s px); the big chart scrolls inside its frame %s" % (
                      sorted(set(t["w"] for t in s.get("cards") or []))[:2], s.get("wide"), s.get("frame")))
            for _ in range(12):
                if s.get("inBlock"):
                    break
                page.wait_for_timeout(500)
                s = look(page)
            r.log("section badges on the phone: %s" % s.get("badges"))
            check(s.get("inBlock") == ["\u00a71.11"], "on the phone too the block is one numbered panel with its own number (%s); the numbering reads this page's other blocks by size there, as it did before" % s.get("inBlock"))
            check(not errs2, "no script error on the phone%s" % ("" if not errs2 else ": %s" % errs2[:3]))
            snap(page, "16-phone-charts", "#plumbing-gauges [data-pg-anchor=top]", quality=52, offset=6)
            snap(page, "17-phone-all-together", "#plumbing-gauges [data-pg-anchor=mix]", quality=52, offset=6)
            ctx.close()
            browser.close()

        for k2, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k2, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), gauges=doc["n"], worst=h["worst"], screenshots=len(shots))
        if not fails:
            r.ok("the twenty-three plumbing gauges work at the top of the live page: %s/plumbing.html" % BASE)


if __name__ == "__main__":
    main()
