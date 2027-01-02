#!/usr/bin/env python3
"""ops 7244 - read only, re-runnable: Treasuries and primary dealers on the live Fails to deliver desk, in a real browser.

Khalid, 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... and go back
with all the data to 1996 so we can clearly see what happen during crisis also implement great visuals for easy data
analysis and early detection of anomalies and crisis".

  1. the site serves the changed page and the new script (waits for the Pages deploy)
  2. the desk as it was: the SEC view opens first, with its tiles and chart; the switch above it names the dealers'
     newest week and level before that view is opened
  3. the dealers view, by clicking the switch: this week's tiles against the engine's document; the long chart (two
     lines, every named crisis shaded, hover, range, scale, class); the alarm map; a card a crisis; the table of which
     class moved and a click from it into the chart; every alarm (level, sort, the whole list); the daily series;
     every week (a year filtered, the whole list); the week of 2008-10-22 as the New York Fed has it; sections
     numbered in page order; nothing off the side
  4. back to the SEC view by the switch; the address with #dealers opens the dealers view directly; a phone's width
  5. no script error anywhere

Screenshots are kept in the report (SHOT blocks) to be LOOKED at. Nothing is written, nothing is invoked. The sign-in
held in the browser is made up (no account is touched).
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
NAME = "ops_7244_dealer_fails_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
LOOK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.replace(/\\s+/g, ' ').trim() : null; }, n = sel => document.querySelectorAll(sel).length,
    shown = id => { const e = document.getElementById(id); return !!e && !e.hidden && e.getBoundingClientRect().height > 0; };
  return { equity: shown('s-symbol') && shown('s-method'), dealers: shown('s-dl-now') && shown('s-dl-method'), hash: location.hash,
    loose: [...document.querySelectorAll('.jh-secbadge:not(.sub)')].filter(b => b.getBoundingClientRect().height > 0).map(b => b.textContent).filter(x => !/^§\\d+$/.test(x) || ![...document.querySelectorAll('section[data-jh-sec]')].some(s => !s.hidden && '§' + s.dataset.jhSec === x)),
    embedOnly: [...document.querySelectorAll('section[data-jh-sec]')].filter(s => !s.hidden && s.getBoundingClientRect().height > 0).map(s => s.id), teaser: t('dlf-teaser'), views: [...document.querySelectorAll('[data-dlview]')].map(b => b.dataset.dlview + (b.classList.contains('on') ? ' (on)' : '')),
    ftdStatus: t('ftd-status'), ftdTiles: n('#ftd-glance .ftd-tile'), ftdBars: n('#ftd-totals svg rect:not(.ftd-hit)'), ftdAll: n('#ftd-all-body tbody tr'),
    status: t('dlf-status'), tiles: [...document.querySelectorAll('#dlf-now .dlf-tile')].map(e => ({ cls: e.dataset.class, level: e.dataset.level, text: e.innerText.replace(/\\s+/g, ' ').trim() })),
    lines: n('#dlf-long path.dlf-line'), bands: n('#dlf-long rect.dlf-band'), epLabels: n('#dlf-long text.dlf-ep'), strip: n('#dlf-long rect.dlf-alarm'), marks: n('#dlf-long line.dlf-mark'),
    read: t('dlf-long-read'), legend: t('dlf-legend'), on: [...document.querySelectorAll('#s-dl-long .ftd-seg button.on')].map(b => b.innerText.trim()), ranges: [...document.querySelectorAll('#dlf-range button')].map(b => b.innerText.trim()),
    mapRows: n('#dlf-map text.dlf-rowname'), mapCells: n('#dlf-map rect.dlf-cell'), mapRead: t('dlf-map-read'),
    cards: n('#dlf-crises .dlf-card'), card0: (document.querySelector('#dlf-crises .dlf-card') || {}).innerText || null, noData: n('#dlf-crises .dlf-none'), matrixRows: n('#dlf-matrix tbody tr'),
    alarmRows: n('#dlf-alarms tbody tr'), alarmCount: t('dlf-alarm-count'), alarmFirst: ((document.querySelector('#dlf-alarms tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(), alarmMore: !(document.getElementById('dlf-alarm-more') || {}).hidden,
    dailyBars: n('#dlf-daily rect.dlf-day'), dailyRead: t('dlf-daily-read'), weekRows: n('#dlf-weeks tbody tr'), weekCount: t('dlf-week-count'), weekFirst: ((document.querySelector('#dlf-weeks tbody tr') || {}).innerText || '').replace(/\\s+/g, ' ').trim(),
    notes: n('#dlf-notes li'), sources: n('#dlf-sources li'),
    badges: ['s-symbol', 's-glance', 's-totals', 's-boards', 's-all', 's-method', 's-dl-now', 's-dl-long', 's-dl-map', 's-dl-crises', 's-dl-alarms', 's-dl-daily', 's-dl-weeks', 's-dl-method'].map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return b ? b.textContent : null; }),
    gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    frames: ['dlf-long', 'dlf-map', 'dlf-daily', 'dlf-matrix', 'dlf-alarms', 'dlf-weeks'].map(id => { const e = document.getElementById(id); return e ? [id, e.scrollWidth, e.clientWidth] : [id, null, null]; }) }; }"""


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


def bn(mn):
    b = abs(mn) / 1000.0
    return ("-" if mn < 0 else "") + "$" + (format(int(round(b)), ",") if b >= 100 else "%.1f" % b if b >= 1 else "%.2f" % b) + "bn"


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

        r.heading("ops 7244 - Treasuries and primary dealers on the live Fails to deliver desk (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver/dealers.json")["Body"].read())
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        weeks, cols = doc["weeks"], doc["cols"]
        by = {c["key"]: c for c in doc["classes"]}
        above = [c for c in doc["classes"] if c["level"]]
        r.log("the engine's document: %d weeks %s .. %s, generated %s; above normal: %s" % (len(weeks), weeks[0], weeks[-1], doc["generated_at"][:19], [(c["name"], c["level_name"]) for c in above] or "none"))

        r.section("0. the total is the one the OFR's monitor charts (Short-term Funding Monitor, chart 29)")
        import gzip
        for side, mnemonic in (("deliver", "NYPD-PD_AFtD_TOT-A"), ("receive", "NYPD-PD_AFtR_TOT-A")):
            try:
                kept = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/ofr/series/%s.json.gz" % mnemonic)["Body"].read()))
                ts = ((kept.get("payload") or {}).get(mnemonic) or {}).get("timeseries") or {}
                ofr = {str(x[0])[:10]: x[1] for part in ts.values() if isinstance(part, list) for x in part if isinstance(x, list) and len(x) >= 2 and x[1] is not None}
                mine = dict(zip(weeks, cols["all.%s" % side]))
                both = sorted(d for d in ofr if mine.get(d) is not None)
                apart = [d for d in both if abs(ofr[d] - mine[d] * 1e6) >= 0.5]
                equal = len(both) - len(apart)
                check(len(both) > 500 and equal >= 0.95 * len(both), "All four classes, to %s: equal to the OFR's %s on %d of the %d weeks both carry (%s .. %s; the OFR's series starts in 2015)" % (
                    side, mnemonic, equal, len(both), both[0] if both else None, both[-1] if both else None))
                rel = sorted(abs(ofr[d] - mine[d] * 1e6) / max(1.0, mine[d] * 1e6) for d in apart)
                r.log("    the %d weeks apart: by years %s; the middle difference %.2f%%, the largest %.1f%%; e.g. %s" % (
                    len(apart), json.dumps({y: sum(1 for d in apart if d[:4] == y) for y in sorted({d[:4] for d in apart})}),
                    100 * rel[len(rel) // 2] if rel else 0, 100 * rel[-1] if rel else 0,
                    "; ".join("%s OFR %s here %s" % (d, format(int(ofr[d] / 1e6), ","), format(mine[d], ",")) for d in apart[:3] + apart[-3:])))
                parts = [("treasury", "NYPD-PD_AFt%s_T-A"), ("mbs", "NYPD-PD_AFt%s_AG_MBS-A")]
                for cls, pattern in parts:
                    name = pattern % ("D" if side == "deliver" else "R")
                    try:
                        k2 = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/ofr/series/%s.json.gz" % name)["Body"].read()))
                        t2 = ((k2.get("payload") or {}).get(name) or {}).get("timeseries") or {}
                        o2 = {str(x[0])[:10]: x[1] for part in t2.values() if isinstance(part, list) for x in part if isinstance(x, list) and len(x) >= 2 and x[1] is not None}
                        m2 = dict(zip(weeks, cols["%s.%s" % (cls, side)]))
                        b2 = [d for d in sorted(o2) if m2.get(d) is not None]
                        r.log("    %s against %s: equal on %d of %d weeks; apart in the weeks the total is apart: %d" % (
                            cls, name, sum(1 for d in b2 if abs(o2[d] - m2[d] * 1e6) < 0.5), len(b2), sum(1 for d in apart if d in o2 and m2.get(d) is not None and abs(o2[d] - m2[d] * 1e6) >= 0.5)))
                    except Exception as e:  # noqa: BLE001
                        r.log("    %s not compared: %s" % (name, type(e).__name__))
            except Exception as e:  # noqa: BLE001
                check(False, "the OFR bank's %s could not be compared: %s" % (mnemonic, type(e).__name__))

        r.section("1. the site serves the changed page and the new script")
        want = {"/fails-to-deliver.html": ['data-dlview="dealers"', 'data-ftd-view="dealers" hidden', "jh-dealer-fails.js", "599 of 620 weeks", 'id="dlf-matrix"', 'data-jh-sec="14"', 'id="ftd-host"'],
                "/jh-dealer-fails.js": ["JHDealerFails", "data-dlzoom", "timeLabels", "section[data-jh-sec]", "hashchange"]}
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
                    page.wait_for_timeout(350)
                shots[name] = page.screenshot(type="jpeg", quality=quality)

            r.section("2. the desk as it was, and the switch above it")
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
                if seen.get("ftdTiles") and seen.get("ftdBars") and "week to" in (seen.get("teaser") or ""):
                    break
                page.wait_for_timeout(1000)
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(seen.get("equity") and not seen.get("dealers") and seen.get("views") == ["equity (on)", "dealers"], "it opens on the SEC view, as before: %s" % seen.get("views"))
            check(seen.get("ftdTiles") == 7 and (seen.get("ftdBars") or 0) >= len(desk["dates"]) and day(desk["as_of"]) in (seen.get("ftdStatus") or ""),
                  "the SEC desk is drawn as it was: seven tiles, %s bars, status of %s" % (seen.get("ftdBars"), day(desk["as_of"])))
            want_teaser = "week to %s" % day(doc["as_of"])
            check(want_teaser in (seen.get("teaser") or "") and all(c["name"] in seen["teaser"] and c["level_name"].lower() in seen["teaser"].lower() for c in above),
                  "the switch already says the dealers' newest week and what is above normal: %s" % seen.get("teaser"))
            snap(page, "1-switch-and-sec-view")

            r.section("3. the dealers view")
            page.click("button[data-dlview='dealers']")
            for _ in range(40):
                seen = look(page)
                if seen.get("dealers") and len(seen.get("tiles") or []) == 5 and seen.get("lines"):
                    break
                page.wait_for_timeout(700)
            check(seen.get("dealers") and not seen.get("equity") and seen.get("hash") == "#dealers" and seen.get("views") == ["equity", "dealers (on)"], "a click on the switch opens it and the address says #dealers")
            check(("Week to %s" % day(doc["as_of"])) in (seen.get("status") or "") and format(len(weeks), ",") in seen["status"] and day(weeks[0]) in seen["status"], "the status line: %s" % str(seen.get("status"))[:260])
            tiles = {t["cls"]: t for t in seen.get("tiles") or []}
            ok_tiles = len(tiles) == 5
            for key, c in by.items():
                t = tiles.get(key) or {}
                good = t.get("level") == (c["level_name"] or "none") and bn(c["deliver"]["usd_mn"]) in (t.get("text") or "") and bn(c["receive"]["usd_mn"]) in t["text"]
                ok_tiles = ok_tiles and good
                r.log("    %-18s %-9s %s" % (c["name"], t.get("level"), str(t.get("text"))[:230]))
            check(ok_tiles, "five tiles, each with the document's own figures and level (Treasuries to deliver %s, to receive %s)" % (bn(by["treasury"]["deliver"]["usd_mn"]), bn(by["treasury"]["receive"]["usd_mn"])))
            snap(page, "2-dealers-this-week", "#ftd-views")
            check(seen.get("lines") == 2 and seen.get("bands") == len(doc["episodes"]) and seen.get("marks") == len(doc["marks"]) and (seen.get("strip") or 0) > 50,
                  "the long chart: two lines, %s named stretches shaded (%s named above it), %s rule marks, the alarm strip (%s pieces)" % (seen.get("bands"), seen.get("epLabels"), seen.get("marks"), seen.get("strip")))
            check(("Week to %s" % day(doc["as_of"])) in (seen.get("read") or "") and bn(by["treasury"]["deliver"]["usd_mn"]) in seen["read"], "the line under it starts on the newest week: %s" % str(seen.get("read"))[:200])
            snap(page, "3-long-chart-since-1990", "#s-dl-long")
            box = page.evaluate("() => { const q = document.querySelector('#dlf-long .dlf-hit').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            at = weeks.index("2008-10-22")
            page.mouse.move(box[0] + box[2] * at / (len(weeks) - 1), box[1] + box[3] / 2)
            page.wait_for_timeout(300)
            moved = look(page).get("read") or ""
            check("2008" in moved and "extreme" in moved.lower() and "Lehman" in moved, "hovering over autumn 2008 reads that week and its level: %s" % moved[:230])
            page.click("#dlf-range button[data-dlrange='1996']")
            page.click("#dlf-scale button[data-dlscale='linear']")
            page.click("#dlf-class button[data-dlcls='mbs']")
            page.click("#dlf-smooth button[data-dlsmooth='avg']")
            page.wait_for_timeout(400)
            now = look(page)
            check(set(now.get("on") or []) >= {"Agency MBS", "Both sides", "Since 1996", "Even steps", "Four-week average"} and "Agency MBS to deliver" in (now.get("legend") or ""),
                  "class, range, scale and smoothing each redraw the chart: %s" % now.get("on"))
            page.click("#dlf-side button[data-dlside='deliver']")
            page.wait_for_timeout(300)
            check(look(page).get("lines") == 1, "To deliver alone draws one line")
            page.click("#dlf-side button[data-dlside='both']")
            page.click("#dlf-class button[data-dlcls='treasury']")
            page.click("#dlf-smooth button[data-dlsmooth='week']")
            page.click("#dlf-range button[data-dlrange='all']")
            page.click("#dlf-scale button[data-dlscale='log']")
            page.wait_for_timeout(300)
            now = look(page)
            check(now.get("mapRows") == 5 and (now.get("mapCells") or 0) > 100 and ("Week to %s" % day(doc["as_of"])) in (now.get("mapRead") or ""), "the alarm map: five rows, %s lit pieces; %s" % (now.get("mapCells"), str(now.get("mapRead"))[:200]))
            snap(page, "4-alarm-map-and-crises", "#s-dl-map")
            check(now.get("cards") == len(doc["episodes"]) and now.get("noData") == 0 and "Year-end 2025" in (now.get("card0") or ""), "a card for each of the %d named stretches, newest first" % len(doc["episodes"]))
            page.click("#dlf-crisis-class button[data-dlcrisis='corporate']")
            page.wait_for_timeout(400)
            corp = look(page)
            early = sum(1 for e in doc["episodes"] if "corporate.deliver" not in e["series"])
            check(corp.get("cards") == len(doc["episodes"]) and corp.get("noData") == early, "for Corporate the %d stretches before July 2001 say they were not collected" % early)
            page.click("#dlf-crisis-class button[data-dlcrisis='treasury']")
            check(now.get("matrixRows") == len(doc["episodes"]), "the table of which class moved has a row a stretch (%s)" % now.get("matrixRows"))
            snap(page, "5-which-class-moved", "#dlf-matrix")
            page.click("#dlf-matrix button[data-dlzoom^='2008-09-17']")
            page.wait_for_timeout(600)
            zoomed = look(page)
            custom = [x for x in zoomed.get("ranges") or [] if "2008" in x]
            check(bool(custom) and custom[0] in (zoomed.get("on") or []) and "Even steps" in zoomed["on"], "a click on Lehman in that table opens those weeks on the chart: %s" % custom)
            snap(page, "6-lehman-on-the-chart", "#s-dl-long")
            page.click("#dlf-range button[data-dlrange='all']")
            page.click("#dlf-scale button[data-dlscale='log']")
            high = [a for a in doc["alarms"] if a["level"] >= 2]
            check(zoomed.get("alarmRows") == min(60, len(high)) and format(len(high), ",") in (zoomed.get("alarmCount") or ""), "every alarm: %s stretches at high or extreme, the first sixty shown (%s)" % (len(high), zoomed.get("alarmCount")))
            if zoomed.get("alarmMore"):
                page.click("#dlf-alarm-more")
                page.wait_for_timeout(400)
                check(look(page).get("alarmRows") == len(high), "Show all opens the whole list: %d rows" % len(high))
            first = look(page).get("alarmFirst")
            page.click("#dlf-alarms th[data-dlsort='x']")
            page.wait_for_timeout(400)
            by_x = look(page).get("alarmFirst") or ""
            page.click("#dlf-alarms th[data-dlsort='x']")
            page.wait_for_timeout(400)
            turned = look(page).get("alarmFirst") or ""
            top = max(high, key=lambda a: a["x"] or 0)
            check(by_x != first and turned != by_x and ("%.1f" % top["x"]) in by_x, "a click on Most times normal sorts by it (first: %s), a second turns it over (%s)" % (by_x[:90], turned[:60]))
            page.click("#dlf-floor button[data-dlfloor='3']")
            page.wait_for_timeout(400)
            extreme = sum(1 for a in doc["alarms"] if a["level"] == 3)
            check(look(page).get("alarmRows") == min(60, extreme), "Extreme only: %d stretches" % extreme)
            snap(page, "7-every-alarm", "#s-dl-alarms")
            page.click("#dlf-floor button[data-dlfloor='2']")
            days = len((doc.get("daily") or {}).get("dates") or [])
            now = look(page)
            check(now.get("dailyBars") == days and days > 100 and day(doc["daily"]["dates"][-1]) in (now.get("dailyRead") or ""), "the daily series: %s bars to %s" % (now.get("dailyBars"), doc["daily"]["dates"][-1]))
            check(now.get("weekRows") == 104 and format(len(weeks), ",") in (now.get("weekCount") or "") and day(weeks[-1]) in (now.get("weekFirst") or ""), "every week: the newest 104 of %s shown, newest first" % format(len(weeks), ","))
            page.fill("#dlf-week-q", "2008-10-22")
            page.wait_for_timeout(500)
            one = look(page)
            want_row = "Oct 22, 2008 %s %s" % (bn(cols["treasury.deliver"][at]), bn(cols["treasury.receive"][at]))
            check(one.get("weekRows") == 1 and want_row in (one.get("weekFirst") or "") and "$2,684bn" in one["weekFirst"], "the week of 2008-10-22 reads as the New York Fed has it: %s" % one.get("weekFirst"))
            page.fill("#dlf-week-q", "2008")
            page.wait_for_timeout(500)
            check(look(page).get("weekRows") == sum(1 for w in weeks if w.startswith("2008")), "typing 2008 leaves that year's weeks")
            page.fill("#dlf-week-q", "")
            page.wait_for_timeout(400)
            page.click("#dlf-week-more")
            page.wait_for_timeout(900)
            check(look(page).get("weekRows") == len(weeks), "Show all opens every week: %s rows" % format(len(weeks), ","))
            snap(page, "8-daily-and-every-week", "#s-dl-daily")
            csv_lines = page.evaluate("() => window.JHDealerFails.csv ? 1 : 0")
            check(csv_lines == 1 and now.get("notes", 0) >= 8 and now.get("sources") == 3, "the notes (%s) and the three sources are written out" % now.get("notes"))
            badges = look(page).get("badges")
            for _ in range(12):
                if badges and all(badges[6:]):
                    break
                page.wait_for_timeout(500)
                badges = look(page).get("badges")
            # the numbers are the site's section list's (config/section-registry.json, append-only), not the page's own
            # order: what matters is one whole number a section, none twice, the dealers' eight in rising order
            nums = [int(b[1:]) if b and re.fullmatch("§[0-9]+", b) else None for b in (badges or [])]
            check(len(nums) == 14 and None not in nums and len(set(nums)) == 14 and nums[6:] == sorted(nums[6:]),
                  "every section carries one whole number of its own, the dealers' eight in rising order: %s | %s" % ((badges or [])[:6], (badges or [])[6:]))
            loose = look(page).get("loose")
            check(loose == [], "no section number on the page but those of the eight sections shown%s" % ("" if not loose else ": %s" % loose))
            now = look(page)
            check(now.get("wide") == 0, "nothing runs off the side at 1440 (page overflow %s px)" % now.get("wide"))
            over = [f for f in now.get("frames") or [] if f[1] is not None and f[1] > f[2] + 1]
            check(not over, "every chart and table fits its frame at 1440%s" % ("" if not over else ": %s" % over))

            r.section("4. back, the direct address, a phone")
            page.click("button[data-dlview='equity']")
            page.wait_for_timeout(500)
            back = look(page)
            check(back.get("equity") and not back.get("dealers") and back.get("hash") == "" and back.get("ftdTiles") == 7 and (back.get("badges") or []) == (badges or []),
                  "the switch goes back to the SEC view, as it was (sections %s)" % (back.get("badges") or [])[:6])
            check(back.get("loose") == [], "and no other section number is on the page%s" % ("" if not back.get("loose") else ": %s" % back.get("loose")))
            page.evaluate("() => { location.hash = '#dealers'; }")
            page.wait_for_timeout(1500)
            again = look(page)
            check(again.get("dealers") and not again.get("equity"), "a link to #dealers followed on the open page opens the dealers view")
            number = dict(zip(['s-symbol', 's-glance', 's-totals', 's-boards', 's-all', 's-method', 's-dl-now', 's-dl-long', 's-dl-map', 's-dl-crises', 's-dl-alarms', 's-dl-daily', 's-dl-weeks', 's-dl-method'],
                              [(b or "§")[1:] for b in (badges or [])]))
            r.log("    the long chart's own address: fails-to-deliver.html#%s (the alarm map #%s, each crisis #%s, every alarm #%s)" % (
                number.get("s-dl-long"), number.get("s-dl-map"), number.get("s-dl-crises"), number.get("s-dl-alarms")))
            for sec, only in ((number.get("s-dl-long") or "?", "s-dl-long"), (number.get("s-glance") or "?", "s-glance")):
                page.goto("%s/fails-to-deliver.html?embed=%s&t=%d" % (BASE, sec, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                alone = {}
                for _ in range(30):
                    page.wait_for_timeout(800)
                    alone = look(page)
                    if alone.get("embedOnly") == [only] and (only != "s-dl-long" or alone.get("lines")):
                        break
                check(alone.get("embedOnly") == [only], "section %s shown alone (as the home page's Add bar asks for it) draws only that section: %s" % (sec, alone.get("embedOnly")))
                if only == "s-dl-long":
                    snap(page, "10-section-8-alone")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs2 = []
            page.on("pageerror", lambda e: errs2.append(str(e)[:180]))
            page.goto("%s/fails-to-deliver.html?t=%d#dealers" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(3000)
            phone = {}
            for _ in range(40):
                phone = look(page)
                if phone.get("dealers") and len(phone.get("tiles") or []) == 5 and phone.get("lines"):
                    break
                page.wait_for_timeout(800)
            check(phone.get("dealers") and not phone.get("equity") and len(phone.get("tiles") or []) == 5, "the address ending #dealers opens the dealers view directly")
            check(phone.get("wide") == 0, "on a phone's width nothing runs off the side (page overflow %s px); the wide charts scroll inside their frames: %s" % (
                phone.get("wide"), [f for f in phone.get("frames") or [] if f[1] and f[1] > f[2] + 1]))
            snap(page, "9-phone", "#ftd-views", quality=55)
            check(not errs2, "no script error on the phone%s" % ((": " + "; ".join(errs2[:3])) if errs2 else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), as_of=doc["as_of"], weeks=len(weeks), above_normal=len(above), screenshots=len(shots))
        if not fails:
            r.ok("Treasuries and primary dealers work on the live site: %s/fails-to-deliver.html#dealers" % BASE)


if __name__ == "__main__":
    main()
