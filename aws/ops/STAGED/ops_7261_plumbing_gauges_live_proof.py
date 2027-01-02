#!/usr/bin/env python3
"""ops 7261 - read only, re-runnable: the thirteen plumbing gauges on the live Plumbing page, in a real browser.

Khalid, 2026-12-06: "What other data can we add to my system that would detect plumbing stress? Scan my system and
add all the data that my system dont have that would detect plumbing stress".

Opens https://justhodl.ai/plumbing.html as a signed-in visitor would see it and checks, against the engine's own
document in the bucket: the block sits right under the composite; thirteen tiles in four groups, each with the
document's figure and level; the status line names every gauge above its normal; a click opens a gauge with its whole
record drawn, its named stresses and every stretch above normal; hovering reads a date; ranges redraw; the page's own
parts (the composite, its layers, the glance, the all-indicators table) are as they were; nothing runs off the side at
1440 px or on a phone. Screenshots travel in the report. Nothing is written; no engine is run.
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
NAME = "ops_7261_plumbing_gauges_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
LOOK = """() => { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = e => e ? e.innerText.replace(/\\s+/g, ' ').trim() : null,
    host = q('#plumbing-gauges'), box = e => e ? e.getBoundingClientRect() : null, comp = q('#composite'), layers = q('.layers');
  const order = (a, b) => !!a && !!b && !!(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING);
  return { host: !!host, underComposite: order(comp, host) && order(host, layers), status: t(q('#plumbing-gauges [data-pg-status]')),
    groups: [...document.querySelectorAll('#plumbing-gauges .pg-group')].map(g => [g.dataset.pgGroup, g.querySelectorAll('.pg-tile').length]),
    tiles: [...document.querySelectorAll('#plumbing-gauges .pg-tile')].map(e => ({ id: e.dataset.pgGauge, level: e.dataset.level, on: e.getAttribute('aria-pressed'), text: t(e), spark: e.querySelectorAll('svg.pg-spark path').length })),
    open: (q('#plumbing-gauges .pg-detail') || { dataset: {} }).dataset.pgDetail || null, name: t(q('#plumbing-gauges .pg-dn')),
    line: n('#plumbing-gauges .pg-chart path.pg-line'), level: n('#plumbing-gauges .pg-chart path.pg-level'), normal: n('#plumbing-gauges .pg-chart path.pg-normal'),
    bands: n('#plumbing-gauges .pg-chart rect.pg-band'), fills: n('#plumbing-gauges .pg-chart polygon.pg-bandfill'), strip: n('#plumbing-gauges .pg-chart rect.pg-alarm'),
    labels: [...document.querySelectorAll('#plumbing-gauges .pg-chart text.pg-ep')].map(e => e.textContent), axis: [...document.querySelectorAll('#plumbing-gauges .pg-chart text.pg-ax')].map(e => e.textContent).slice(0, 9),
    read: t(q('#plumbing-gauges [data-pg-read]')), range: [...document.querySelectorAll('#plumbing-gauges .pg-seg button[aria-pressed=true]')].map(b => b.innerText.trim()),
    fine: [...document.querySelectorAll('#plumbing-gauges .pg-detail .pg-fine')].map(t).slice(0, 3), episodes: n('#plumbing-gauges table.pg-episodes tbody tr'),
    alarms: n('#plumbing-gauges table.pg-alarms tbody tr'), more: t(q('#plumbing-gauges [data-pg-all]')), notes: n('#plumbing-gauges .pg-notes li'),
    badge: (() => { const b = document.querySelector('.jh-secbadge[data-for="plumbing-gauges"]') || (host && host.querySelector('.jh-secbadge')); return b ? b.textContent : null; })(),
    badges: [...document.querySelectorAll('.jh-secbadge')].map(b => (b.dataset.for || '') + '=' + b.textContent).slice(0, 40),
    composite: t(q('#compLabel')), score: t(q('#compScore')), layerCards: n('.layers .layer'), glance: !!q('[data-glance="plumbing"]') && q('[data-glance="plumbing"]').children.length, jed: !!q('[data-jed="plumbing"]'),
    indicatorRows: n('#indicatorTable tbody tr') || n('table tbody tr'), gate: document.documentElement.classList.contains('jh-landing-on'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, frame: (() => { const f = q('#plumbing-gauges [data-pg-frame]'); return f ? [f.scrollWidth, f.clientWidth] : null; })() }; }"""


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
    return {"$bn": neg + "$" + body + "bn", "bp": neg + body + " bp", "x": neg + body + "×", "%": neg + body + "%", "net %": ("+" if v > 0 else neg) + body + "%"}.get(g["unit"], neg + body)


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7261 - the plumbing gauges on the live Plumbing page (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/plumbing-gauges.json")["Body"].read())
        G = {g["id"]: g for g in doc["gauges"]}
        h = doc["headline"]
        r.log("the engine's document: %d gauges, generated %s, engine %s; counts %s; above normal %s; late %s" % (
            doc["n"], doc["generated_at"], doc.get("version"), json.dumps(h["counts"]), [(a["id"], a["level"]) for a in h["above_normal"]], h["late"]))

        r.section("1. the site serves the changed page, the new script and the document")
        want = {"/plumbing.html": ['id="plumbing-gauges"', "data-plumbing-gauges", "jh-plumbing-gauges.js", 'id="composite"', 'data-jed="plumbing"'],
                "/jh-plumbing-gauges.js": ["JHPlumbingGauges", "data-pg-gauge", "plumbing-gauges.json"],
                "/data/plumbing-gauges.json": ['"contract":"plumbing-gauges.v1"', '"dlod_peak"']}
        served, lacking = {}, {}
        for _ in range(12):
            served, lacking = {}, {}
            for path, needles in want.items():
                try:
                    text = fetch("%s%s?t=%d" % (BASE, path, time.time() * 1000))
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

            def snap(page, name, sel=None, quality=60):
                if sel:
                    page.evaluate("(s) => document.querySelector(s).scrollIntoView({ block: 'start' })", sel)
                    page.wait_for_timeout(400)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            def press(page, sel, wait=500):
                page.evaluate("(s) => document.querySelector(s).click()", sel)
                page.wait_for_timeout(wait)

            r.section("2. the block under the composite")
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
                if len(seen.get("tiles") or []) == doc["n"] and seen.get("line") and (seen.get("composite") or "—") != "—":
                    break
                page.wait_for_timeout(700)
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(seen.get("host") and seen.get("underComposite"), "the block sits between the composite and its layers")
            check(seen.get("groups") == [[g["id"], len(g["gauges"])] for g in doc["groups"]], "four groups: %s" % seen.get("groups"))
            wrong = []
            for t in seen.get("tiles") or []:
                g = G.get(t["id"])
                figure = fmt(g["now"]["value"], g, t["id"] == "basis_unwind") if g else None
                if not g or t["level"] != g["now"]["level"] or figure not in t["text"] or g["short"].lower() not in t["text"].lower() or day(g["now"]["date"]) not in t["text"] or not t["spark"]:
                    wrong.append((t["id"], figure, t["text"][:90]))
                r.log("    %-14s %-9s %s" % (t["id"], t["level"], t["text"][:150]))
            check(len(seen.get("tiles") or []) == doc["n"] and not wrong, "%d tiles, each with the document's figure, level, date and a line of its record%s" % (len(seen.get("tiles") or []), "" if not wrong else " - differing: %s" % wrong[:4]))
            above = h["above_normal"]
            lead = "%d of %d gauges stand above their normal" % (len(above), doc["n"]) if above else "All %d gauges stand at their normal" % doc["n"]
            check(lead in (seen.get("status") or "") and all(a["name"] in seen["status"] for a in above), "the status line: %s" % (seen.get("status") or "")[:330])
            first = above[0]["id"] if above else doc["gauges"][0]["id"]
            g = G[first]
            runs = sum(1 for i, v in enumerate(g["grade"]) if v and (i == 0 or g["grade"][i - 1] != v))
            check(seen.get("open") == first and seen.get("name") == g["name"], "it opens on the gauge furthest above its normal: %s" % seen.get("name"))
            inside = sum(1 for e in doc["episodes"] if e["to"] >= g["first"] and e["from"] <= g["last"])
            check(seen.get("line") == 1 and seen.get("bands") == inside and seen.get("strip") == runs and seen.get("range") == ["All"],
                  "its whole record is drawn: the line, %s named stretches shaded (%s fall inside its record), the alarm strip in %s pieces (%s by the document); labels %s" % (
                      seen.get("bands"), inside, seen.get("strip"), runs, seen.get("labels")))
            newest = "%s · %s %s" % (day(g["last"]), g["short"].lower(), fmt(g["now"]["value"], g))
            check((seen.get("read") or "").startswith(newest), "the line under the chart starts on the newest reading: %s" % seen.get("read"))
            check(seen.get("episodes") == len(g["episodes"]) and seen.get("alarms") == min(8, len(g["alarms"])) and seen.get("notes") == len(doc["notes"]),
                  "its named stresses (%s rows), its stretches above normal (%s shown of %s) and the notes (%s)" % (seen.get("episodes"), seen.get("alarms"), len(g["alarms"]), seen.get("notes")))
            snap(page, "1-under-the-composite", "#composite")
            snap(page, "2-the-thirteen-gauges", "#plumbing-gauges")
            snap(page, "3-the-open-gauge", "#plumbing-gauges .pg-detail")

            r.section("3. a click opens any gauge; hovering reads a date; ranges redraw")
            if len(g["alarms"]) > 8:
                press(page, "#plumbing-gauges [data-pg-all]")
                check(look(page).get("alarms") == len(g["alarms"]), "Show all opens every stretch above normal: %d rows" % len(g["alarms"]))
            press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=rde]")
            s = look(page)
            rde = G["rde"]
            check(s.get("open") == "rde" and s.get("fills") == 2 and s.get("level") == 0 and [t["on"] for t in s["tiles"] if t["id"] == "rde"] == ["true"],
                  "reserve scarcity opens with the New York Fed's two bands: %s" % s.get("name"))
            page.evaluate("() => document.querySelector('#plumbing-gauges .pg-chart').scrollIntoView({ block: 'center' })")
            page.wait_for_timeout(400)
            box = page.evaluate("() => { const b = document.querySelector('#plumbing-gauges .pg-chart').getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }")
            i = rde["dates"].index("2019-09-16")
            x = box[0] + (62 + i / (rde["n"] - 1.0) * (1180 - 62 - 16)) / 1180.0 * box[2]
            page.mouse.move(x, box[1] + box[3] * 0.5)
            page.wait_for_timeout(300)
            read = look(page).get("read") or ""
            near = [day(rde["dates"][j]) for j in (i - 1, i, i + 1)]
            check(any(read.startswith(d) for d in near) and "EXTREME" in read.upper(), "hovering over September 2019 reads that week: %s" % read)
            snap(page, "4-reserve-scarcity", "#plumbing-gauges .pg-detail")
            press(page, "#plumbing-gauges [data-pg-range='5y']")
            s = look(page)
            check(s.get("range") == ["5 years"] and s.get("open") == "rde" and s.get("line") == 1, "five years redraws the same gauge: axis %s" % s.get("axis"))
            press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=curve_fit]")
            s = look(page)
            c = G["curve_fit"]
            check(s.get("open") == "curve_fit" and s.get("level") == 1 and s.get("normal") == 1 and s.get("range") == ["5 years"], "the curve gauge opens with its smoothed line and its normal, the range kept")
            press(page, "#plumbing-gauges [data-pg-range='all']")
            s = look(page)
            check(s.get("bands") == 14 and "Lehman" in (s.get("labels") or []), "its whole record since 1996 shades all fourteen named stretches: %s" % s.get("labels"))
            snap(page, "5-curve-since-1996", "#plumbing-gauges .pg-detail")
            press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=basis_short]")
            snap(page, "6-basis-trade", "#plumbing-gauges .pg-detail")
            press(page, "#plumbing-gauges .pg-tile[data-pg-gauge=hf_repo]")
            s = look(page)
            check(s.get("open") == "hf_repo" and s.get("episodes") == len(G["hf_repo"]["episodes"]), "hedge funds' repo borrowing opens: %s" % (s.get("read") or "")[:200])
            snap(page, "7-hedge-fund-repo", "#plumbing-gauges .pg-detail")
            if above:
                press(page, "#plumbing-gauges [data-pg-status] [data-pg-gauge='%s']" % above[-1]["id"])
                check(look(page).get("open") == above[-1]["id"], "a name in the status line opens that gauge: %s" % above[-1]["name"])

            r.section("4. the page's own parts, the section number, a phone")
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
                numbers[sec.get("id")] = "\u00a7" + str(sec["n"])
                for sub in sec.get("sub") or []:
                    numbers[sub.get("id")] = "\u00a7" + str(sub["n"])
            got = dict(b.split("=", 1) for b in (s.get("badges") or []) if "=" in b)
            named = {k: got[k] for k in ("composite", "conceptMap", "alertsHost", "eurodollar-context", "engine-data", "plumbing-gauges") if k in got}
            check(all(k in named for k in ("composite", "engine-data", "plumbing-gauges")) and all(numbers.get(k) == v for k, v in named.items()) and named.get("composite") == "\u00a71.1" and named.get("plumbing-gauges") == "\u00a71.11",
                  "no address moved: each registered section carries its number, and the new block its own (%s)" % named)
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
                if len(s.get("tiles") or []) == doc["n"] and s.get("line"):
                    break
                page.wait_for_timeout(700)
            check(len(s.get("tiles") or []) == doc["n"] and s.get("wide", 1) <= 1 and s.get("frame") and s["frame"][0] > s["frame"][1],
                  "on a phone's width the thirteen tiles and the chart are drawn and nothing runs off the side (page overflow %s px); the chart scrolls inside its frame %s" % (s.get("wide"), s.get("frame")))
            check(not errs2, "no script error on the phone%s" % ("" if not errs2 else ": %s" % errs2[:3]))
            snap(page, "8-phone-gauges", "#plumbing-gauges", quality=55)
            snap(page, "9-phone-chart", "#plumbing-gauges .pg-detail", quality=55)
            ctx.close()
            browser.close()

        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), gauges=doc["n"], worst=h["worst"], screenshots=len(shots))
        if not fails:
            r.ok("the plumbing gauges work on the live site: %s/plumbing.html" % BASE)


if __name__ == "__main__":
    main()
