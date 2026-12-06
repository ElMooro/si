#!/usr/bin/env python3
"""ops 7253 - read only, re-runnable: the stock and fund fails since 2004 on the live Fails to deliver desk, in a real browser.

Khalid, 2026-12-06: "extend the stock and fund to go all the way back ... im more interest in the visual chart on
number of them failing more than anything im more in gaging stress".

  1. the site serves the changed page and the new script (waits for the deploy, up to three minutes)
  2. the desk opens on Stocks and funds as before; under At a glance the stress gauge and the chart since 2004 are drawn
     from the engine's document, figure for figure
  3. the long chart: every count, every range, both scales, hover, a date off the scale; the crises; the alarms; every
     date; the notes
  4. the dealers view and the switch still work; section numbers did not move; a phone's width
Screenshots are embedded in the report (SHOT blocks): decode and LOOK at them. Nothing is written; no engine is run.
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
NAME = "ops_7253_ftd_history_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
SECTIONS = ['s-symbol', 's-glance', 's-fh-now', 's-fh-long', 's-fh-crises', 's-fh-alarms', 's-totals', 's-boards', 's-all', 's-fh-days', 's-method',
            's-dl-now', 's-dl-long', 's-dl-map', 's-dl-crises', 's-dl-alarms', 's-dl-daily', 's-dl-weeks', 's-dl-method']
WANT = {'s-glance': '§1', 's-totals': '§2', 's-boards': '§3', 's-method': '§4', 's-symbol': '§6', 's-all': '§7', 's-dl-now': '§8', 's-dl-long': '§9', 's-dl-map': '§10', 's-dl-crises': '§11',
        's-dl-alarms': '§12', 's-dl-daily': '§13', 's-dl-weeks': '§14', 's-dl-method': '§15', 's-fh-now': '§16', 's-fh-long': '§17', 's-fh-crises': '§18', 's-fh-alarms': '§19', 's-fh-days': '§20'}
LOOK = """(ids) => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
    shown = id => { const e = document.getElementById(id); return !!e && !e.hidden && e.getBoundingClientRect().height > 0; };
  return { equity: shown('s-glance') && shown('s-method'), dealers: shown('s-dl-now'), record: shown('s-fh-now') && shown('s-fh-long') && shown('s-fh-days'), hash: location.hash,
    views: [...document.querySelectorAll('[data-dlview]')].map(b => b.dataset.dlview + (b.classList.contains('on') ? ' (on)' : '')), teaser: t('fh-teaser'),
    ftdStatus: t('ftd-status'), ftdTiles: n('#ftd-glance .ftd-tile'), ftdBars: n('#ftd-totals svg rect:not(.ftd-hit)'),
    status: t('fh-status'), tiles: [...document.querySelectorAll('#fh-now .fh-tile')].map(e => ({ key: e.dataset.series, level: e.dataset.level, text: e.innerText.replace(/\\s+/g, ' ').trim() })),
    day: n('#fh-long path.fh-day'), month: n('#fh-long path.fh-month'), bands: n('#fh-long rect.dlf-band'), epLabels: n('#fh-long text.dlf-ep'), strip: n('#fh-long rect.dlf-alarm'), marks: n('#fh-long line.dlf-mark'),
    off: [...document.querySelectorAll('#fh-long text.fh-offlabel')].map(e => e.textContent), axis: [...document.querySelectorAll('#fh-long text.ftd-ax')].map(e => e.textContent).slice(0, 8),
    read: t('fh-long-read'), legend: t('fh-legend'), what: t('fh-what'), on: [...document.querySelectorAll('#s-fh-long .ftd-seg button.on')].map(b => b.innerText.trim()),
    seriesButtons: [...document.querySelectorAll('#fh-series button')].map(b => b.innerText.trim()), ranges: [...document.querySelectorAll('#fh-range button')].map(b => b.innerText.trim()), markList: n('#fh-marks li'),
    cards: n('#fh-crises .dlf-card'), noData: n('#fh-crises .dlf-none'), card: ((document.querySelector('#fh-crises .dlf-card[data-ep="mar2020"]') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), matrixRows: n('#fh-matrix tbody tr'),
    alarmRows: n('#fh-alarms tbody tr'), alarmCount: t('fh-alarm-count'), alarmFirst: ((document.querySelector('#fh-alarms tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), alarmMore: !(document.getElementById('fh-alarm-more') || {}).hidden,
    dayRows: n('#fh-days tbody tr'), dayCount: t('fh-day-count'), dayFirst: ((document.querySelector('#fh-days tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    notes: n('#fh-notes li'), sources: n('#fh-sources li'),
    badges: Object.fromEntries(ids.map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return [id, b ? b.textContent : null]; })),
    visible: ids.filter(shown), dealerTiles: n('#dlf-now .dlf-tile'), dealerLines: n('#dlf-long path.dlf-line'),
    gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    frames: ['fh-now', 'fh-long', 'fh-crises', 'fh-matrix', 'fh-alarms', 'fh-days'].map(id => { const e = document.getElementById(id); return e ? [id, e.scrollWidth, e.clientWidth] : [id, null, null]; }) }; }"""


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

        r.heading("ops 7253 - stocks and funds since 2004 on the live Fails to deliver desk (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver/market-history.json")["Body"].read())
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        dates, cols, now = doc["dates"], doc["cols"], doc["now"]
        names = {s["key"]: s["name"] for s in doc["series"]}
        r.log("the engine's document: %s dates %s .. %s, generated %s, engine %s; level now %s; above normal: %s" % (
            format(len(dates), ","), dates[0], dates[-1], doc["generated_at"][:19], doc.get("version"), doc["headline"]["level"], [(a["name"], a["level"]) for a in doc["headline"]["above_normal"]] or "none"))

        r.section("1. the site serves the changed page and the new script")
        want = {"/fails-to-deliver.html": ['id="s-fh-now"', 'id="fh-long"', "jh-ftd-history.js", 'id="fh-teaser"', 'data-ftd-view="equity-history"', 'id="ftd-host"'],
                "/jh-ftd-history.js": ["JHFtdHistory", "data-fhzoom", "offScale", "market-history.json"],
                "/data/fails-to-deliver/market-history.json": ['"layer":"market-history"', '"2004-03-22"']}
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
                        return page.evaluate(LOOK, SECTIONS)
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

            r.section("2. the desk, and under At a glance the gauge and the chart since 2004")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/fails-to-deliver.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(3000)
            seen = {}
            for _ in range(40):
                seen = look(page)
                if seen.get("ftdTiles") and len(seen.get("tiles") or []) == 6 and seen.get("month") and seen.get("dayRows") and "since" in (seen.get("teaser") or ""):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2500)          # the section numbers settle after the last block is drawn
            seen = look(page)
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(seen.get("equity") and seen.get("record") and not seen.get("dealers") and seen.get("views") == ["equity (on)", "dealers"], "it opens on Stocks and funds, with the record since 2004 in it: %s" % seen.get("views"))
            check(seen.get("ftdTiles") == 7 and (seen.get("ftdBars") or 0) >= len(desk["dates"]) and day(desk["as_of"]) in (seen.get("ftdStatus") or ""),
                  "the desk itself is drawn as it was: seven tiles, %s bars, status of %s" % (seen.get("ftdBars"), day(desk["as_of"])))
            check(("since %s" % dates[0][:4]) in (seen.get("teaser") or "") and doc["headline"]["level"] in (seen.get("teaser") or "").lower(), "the switch says the record and the level now: %s" % seen.get("teaser"))
            check(day(dates[-1]) in (seen.get("status") or "") and format(len(dates), ",") in seen["status"] and day(dates[0]) in seen["status"], "the status line: %s" % str(seen.get("status"))[:260])
            tiles = {t["key"]: t for t in seen.get("tiles") or []}
            ok_tiles = list(tiles) == ["n10k", "n5", "n13", "new", "n", "usd"]
            for key in tiles:
                t, v = tiles[key], now[key]
                figure = format(v["value"], ",") if key != "usd" else "$%.1fbn" % (v["value"] / 1e9)
                good = t.get("level") == (v["level"] or "none") and figure in t["text"] and ("%.2f×" % v["x"]) in t["text"]
                ok_tiles = ok_tiles and good
                r.log("    %-32s %-9s %s" % (names[key], t.get("level"), t["text"][:200]))
            check(ok_tiles, "six tiles, each with the document's own figure, times normal and level (failing 10,000 shares or more: %s, %s× normal)" % (format(now["n10k"]["value"], ","), now["n10k"]["x"]))
            snap(page, "1-top-of-the-desk")
            snap(page, "2-stress-gauge", "#s-fh-now")

            r.section("3. the chart since 2004")
            episodes = [e for e in doc["episodes"] if e["in_record"]]
            check(seen.get("day") == 1 and seen.get("month") == 1 and seen.get("bands") == len(episodes) and seen.get("epLabels") == len(episodes) and seen.get("marks") == 4 and (seen.get("strip") or 0) >= 12 and seen.get("markList") == 4,
                  "each date and the month's level, %s named stretches shaded (%s named above it), %s rule marks, the alarm strip (%s pieces)" % (seen.get("bands"), seen.get("epLabels"), seen.get("marks"), seen.get("strip")))
            check(seen.get("on") == ["Failing 10,000 shares or more", "All", "Proportional", "Each date and the month"] and len(seen.get("seriesButtons") or []) == 9 and seen.get("ranges") == ["All", "Since 2009", "10 years", "5 years", "2 years", "1 year"],
                  "it opens on the count at 10,000 shares or more, the whole record, a proportional scale: %s" % seen.get("on"))
            check(day(dates[-1]) in (seen.get("read") or "") and format(now["n10k"]["value"], ",") in seen["read"], "the line under it starts on the newest date: %s" % seen.get("read"))
            snap(page, "3-since-2004", "#s-fh-long")
            box = page.evaluate("() => { const b = document.querySelector('#fh-long .fh-hit').getBoundingClientRect(); return [b.left, b.top, b.width, b.height]; }")
            at = dates.index("2008-09-22")
            page.mouse.move(box[0] + box[2] * at / (len(dates) - 1), box[1] + box[3] / 2)
            page.wait_for_timeout(500)
            moved = look(page).get("read") or ""
            check("2008" in moved and "Lehman" in moved, "hovering over September 2008 reads that date: %s" % moved[:220])
            press(page, "[data-fhseries='n13']")
            press(page, "[data-fhrange='2009']")
            press(page, "[data-fhscale='even']")
            press(page, "[data-fhshow='avg']")
            b = look(page)
            check(b.get("on") == ["Failing 13 dates in a row", "Since 2009", "Even steps", "The month’s level"] and b.get("day") == 0 and b.get("month") == 1 and "thirteen" in (b.get("what") or ""),
                  "series, range, scale and what is drawn each redraw the chart: %s" % b.get("on"))
            snap(page, "4-thirteen-in-a-row-since-2009", "#s-fh-long")
            press(page, "[data-fhseries='n10k']")
            press(page, "[data-fhshow='both']")
            press(page, "[data-fhrange='2y']")
            c = look(page)
            check(len(c.get("off") or []) == 1 and "↑" in c["off"][0], "on an even scale a date far off it is drawn to the top edge with its figure: %s (axis %s)" % (c.get("off"), c.get("axis")))
            snap(page, "5-two-years-even-scale", "#s-fh-long")
            press(page, "[data-fhseries='usd']")
            d = look(page)
            check(len(d.get("off") or []) >= 1 and "$" in d["off"][0], "dollars: the one day of June 2026 does not flatten the two years: %s" % d.get("off"))
            press(page, "[data-fhscale='log']")
            press(page, "[data-fhrange='all']")
            press(page, "[data-fhseries='n10k']")

            check(seen.get("cards") == len(doc["episodes"]) and seen.get("noData") == 0 and "1,775" in (seen.get("card") or "") and seen.get("matrixRows") == len(doc["episodes"]),
                  "a card for each of the %s named stretches and a row each in the table; March 2020: %s" % (seen.get("cards"), str(seen.get("card"))[:200]))
            press(page, "[data-fhcrisis='n']")
            e = look(page)
            early = sum(1 for x in doc["episodes"] if "n" not in (x.get("series") or {}))
            check(e.get("noData") == early, "for all securities the %d stretches before September 2008 say it was not published then" % early)
            press(page, "[data-fhcrisis='n13']")
            snap(page, "6-each-crisis", "#s-fh-crises")
            press(page, "#fh-matrix [data-fhzoom='lehman2008']", 1200)
            z = look(page)
            check(z.get("on") and z["on"][0] == "Failing 13 dates in a row" and z.get("bands") in (2, 3) and "back to" in (z.get("legend") or ""), "a click on Lehman opens those dates on the long chart: %s bands, %s" % (z.get("bands"), z.get("on")))
            snap(page, "7-lehman-on-the-chart", "#s-fh-long")
            press(page, "#fh-legend [data-fhrange]")
            press(page, "[data-fhseries='n10k']")

            total = len(doc["alarms"])
            check(seen.get("alarmRows") == min(40, total) and str(total) in (seen.get("alarmCount") or "") and seen.get("alarmMore") == (total > 40), "every alarm: %s (%s rows shown)" % (seen.get("alarmCount"), seen.get("alarmRows")))
            press(page, "[data-fhmore='alarms']")
            check(look(page).get("alarmRows") == total, "Show all opens the whole list: %d rows" % total)
            press(page, "[data-fhaseries='n10k']")
            press(page, "th[data-fhsort='peak_x']")
            f = look(page)
            check(f.get("alarmRows") == sum(1 for a in doc["alarms"] if a["series"] == "n10k") and "Mar 11, 2020" in (f.get("alarmFirst") or "") and "1.73×" in f["alarmFirst"], "the count at 10,000 shares or more, sorted by most times normal, starts with March 2020: %s" % f.get("alarmFirst"))
            press(page, "[data-fhfloor='2']")
            check(look(page).get("alarmRows") == sum(1 for a in doc["alarms"] if a["series"] == "n10k" and a["level"] >= 2), "High and above: %s stretches" % look(page).get("alarmRows"))
            snap(page, "8-every-alarm", "#s-fh-alarms")

            check(seen.get("dayRows") == 60 and format(len(dates), ",") in (seen.get("dayCount") or "") and day(dates[-1]) in (seen.get("dayFirst") or ""), "every settlement date: %s; first row %s" % (seen.get("dayCount"), str(seen.get("dayFirst"))[:120]))
            page.fill("#fh-day-q", "2008-09-22")
            page.wait_for_timeout(600)
            g = look(page)
            check(g.get("dayRows") == 1 and "4,198" in (g.get("dayFirst") or ""), "typing 2008-09-22 leaves that date, as the SEC's file has it: %s" % g.get("dayFirst"))
            page.fill("#fh-day-q", "2020")
            page.wait_for_timeout(600)
            press(page, "[data-fhmore='days']", 900)
            check(look(page).get("dayRows") == sum(1 for x in dates if x[:4] == "2020"), "typing 2020 and Show all lists that year's %d dates" % sum(1 for x in dates if x[:4] == "2020"))
            page.fill("#fh-day-q", "")
            page.wait_for_timeout(500)
            snap(page, "9-every-date", "#s-fh-days")
            check(seen.get("notes") == len(doc["notes"]) and seen.get("sources") == len(doc["sources"]), "the notes (%s) and the source are written out" % seen.get("notes"))

            r.section("4. the two views, the section numbers, a phone")
            badges = seen.get("badges") or {}
            wrong = {k: (badges.get(k), v) for k, v in WANT.items() if badges.get(k) != v}
            check(not wrong, "no address moved: each section carries the number it had, and the five new ones the next (%s)%s" % (
                ", ".join("%s %s" % (k[2:], badges.get(k)) for k in ("s-fh-now", "s-fh-long", "s-fh-crises", "s-fh-alarms", "s-fh-days")), "" if not wrong else " - differing: %s" % wrong))
            check(seen.get("wide") == 0, "nothing runs off the side at 1440 (page overflow %s px)" % seen.get("wide"))
            page.click("button[data-dlview='dealers']")
            h = {}
            for _ in range(30):
                h = look(page)
                if h.get("dealers") and h.get("dealerTiles") == 5 and h.get("dealerLines"):
                    break
                page.wait_for_timeout(700)
            check(h.get("dealers") and not h.get("record") and not h.get("equity") and h.get("dealerTiles") == 5 and h.get("hash") == "#dealers", "the dealers view opens as before and the record leaves with the stocks view: shown %s" % [x[2:] for x in h.get("visible") or []])
            page.click("button[data-dlview='equity']")
            page.wait_for_timeout(1200)
            back = look(page)
            check(back.get("equity") and back.get("record") and not back.get("dealers") and back.get("badges") == badges, "back on Stocks and funds everything is where it was")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/fails-to-deliver.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            phone = {}
            for _ in range(40):
                page.wait_for_timeout(900)
                phone = look(page)
                if len(phone.get("tiles") or []) == 6 and phone.get("month"):
                    break
            check(phone.get("record") and len(phone.get("tiles") or []) == 6 and phone.get("wide") == 0, "on a phone's width the gauge and the chart are drawn and nothing runs off the side (page overflow %s px); wide charts and tables scroll inside their frames: %s" % (
                phone.get("wide"), [x for x in phone.get("frames") or [] if x[1] and x[1] > x[2] + 1]))
            snap(page, "10-phone-gauge", "#s-fh-now", quality=55)
            snap(page, "11-phone-chart", "#s-fh-long", quality=55)
            check(not errs2, "no script error on the phone%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), last=dates[-1], dates=len(dates), level=doc["headline"]["level"], screenshots=len(shots))
        if not fails:
            r.ok("the record since 2004 works on the live site: %s/fails-to-deliver.html" % BASE)


if __name__ == "__main__":
    main()
