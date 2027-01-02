#!/usr/bin/env python3
"""ops 7226 - read only, re-runnable: the Fails to deliver desk and its chart button on the live site, in a real browser.

Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".

  1. the site serves the changed files (waits for the Pages deploy)
  2. the desk on its own page: the status line names the SEC's latest date, the tiles, the totals chart and its hover,
     every board, a board opened whole, sorting, the whole table and its filter, a symbol looked up
  3. on the chart: the bar carries the button once, right before Institutional money; a real click opens the desk in
     the chart's workspace on the chart's own symbol; the cross closes it and the chart is as it was
  4. no script error anywhere

Nothing is written, nothing is invoked. The sign-in held in the browser is made up (no account is touched).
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
NAME = "ops_7226_fails_to_deliver_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
DESK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { status: t('ftd-status'), tiles: n('#ftd-glance .ftd-tile'), tile0: t('ftd-glance') ? document.querySelector('#ftd-glance .ftd-tv').innerText : null,
    classes: n('#ftd-classes .ftd-cls'), bars: n('#ftd-totals svg rect:not(.ftd-hit)'), read: t('ftd-totals-read'), metrics: n('#ftd-metric button'),
    tabs: [...document.querySelectorAll('#ftd-board-tabs button')].map(b => b.innerText), boardRows: n('#ftd-board-body tbody tr'), boardCount: t('ftd-board-tools'),
    boardFirst: (document.querySelector('#ftd-board-body tbody tr') || {}).innerText || null, note: t('ftd-board-note'),
    allRows: n('#ftd-all-body tbody tr'), allTools: t('ftd-all-tools'), allFirst: (document.querySelector('#ftd-all-body tbody tr') || {}).innerText || null,
    sym: t('ftd-sym-body'), symTiles: n('#ftd-sym-body .ftd-tile'), symBars: n('#ftd-sym-chartbox svg rect:not(.ftd-hit)'), symRows: n('#ftd-sym-body details tbody tr'),
    off: [...document.querySelectorAll('#ftd-totals .ftd-off')].map(e => e.textContent), scale: [...document.querySelectorAll('#ftd-scale button')].map(b => b.textContent + (b.classList.contains('on') ? ' (on)' : '')),
    totalsNote: t('ftd-totals-note'), badges: ['s-symbol', 's-glance', 's-totals', 's-boards', 's-all', 's-method'].map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return b ? b.textContent : null; }),
    notes: n('#ftd-notes li'), gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
BAR = """() => { const b = [...document.querySelectorAll('button.wsico.wsdesk')]; return { ids: b.map(x => x.id), ftd: (() => { const e = document.getElementById('btn-ftd'); if (!e) return null;
  const q = e.getBoundingClientRect(); return { label: e.innerText.replace(/\\s+/g, ' ').trim(), title: e.title, shown: q.width > 0 && q.height > 0 }; })() }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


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

        r.heading("ops 7226 - the Fails to deliver desk and its chart button on the live site (read only)")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/fails-to-deliver.json")["Body"].read())
        y, m, d = desk["as_of"].split("-")
        as_of = "%s %d, %s" % (MON[int(m) - 1], int(d), y)
        h = desk["headline"]
        r.log("the engine's document: as of %s, %s securities, generated %s" % (desk["as_of"], format(h["securities"], ","), desk["generated_at"][:19]))

        r.section("1. the site serves the changed files")
        want = {"/fails-to-deliver.html": ['id="ftd-host"', "jh-fails-to-deliver.js", 'id="ftd-scale"', 'data-jh-sec="6"'],       # the build stamps its own ?v= on a script address "/jh-fails-to-deliver.js": ["JHFailsToDeliver", "bucketOf", "offScale"],
                "/jh-chart-engine.js": ["id=btn-ftd "], "/jh-chart-tvrail.js": ['"/fails-to-deliver.html"'], "/chart.html": ["&ftd=20261203"]}
        served = {}
        for _ in range(40):
            served = {}
            for path, needles in want.items():
                try:
                    text = fetch("%s%s?t=%d" % (BASE, path, time.time() * 1000))
                    served[path] = all(n in text for n in needles)
                except Exception:  # noqa: BLE001
                    served[path] = False
            if all(served.values()):
                break
            time.sleep(15)
        for path, ok in served.items():
            check(ok, "%s carries the change" % path)
        if fails:
            return

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, fn=DESK):
                for _ in range(6):
                    try:
                        return page.evaluate(fn)
                    except Exception:  # noqa: BLE001      a navigation in flight: look again
                        page.wait_for_timeout(800)
                return {}

            r.section("2. the desk on its own page")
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
                if seen.get("tiles") and seen.get("bars"):
                    break
                page.wait_for_timeout(1000)
            r.log("status: %s" % str(seen.get("status"))[:300])
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(as_of in (seen.get("status") or ""), "the status line names the SEC's latest date, %s" % as_of)
            check(seen.get("tiles") == 7 and seen.get("tile0") == format(h["securities"], ","), "seven tiles; the first reads %s securities (the document: %s)" % (seen.get("tile0"), format(h["securities"], ",")))
            check((seen.get("classes") or 0) >= 4, "the classes with their dollars are listed (%s)" % seen.get("classes"))
            check((seen.get("bars") or 0) >= len(desk["dates"]) and seen.get("metrics") == 3, "the totals chart draws its bars (%s rectangles for %d dates) with three measures" % (seen.get("bars"), len(desk["dates"])))
            check(as_of in (seen.get("read") or ""), "the readout starts on the latest date: %s" % str(seen.get("read"))[:150].replace("\n", " "))
            page.evaluate("() => document.getElementById('ftd-glance').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["1-desk-glance-and-totals"] = page.screenshot(type="jpeg", quality=72)
            box = page.evaluate("() => { const q = document.querySelector('#ftd-totals .ftd-hit').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            page.mouse.move(box[0] + box[2] * 0.25, box[1] + box[3] / 2)
            page.wait_for_timeout(300)
            moved = look(page).get("read") or ""
            check(moved != seen.get("read") and as_of not in moved, "hovering a bar a quarter of the way along reads another date: %s" % moved[:120].replace("\n", " "))
            named = (desk.get("totals") or {}).get("off_scale", {}).get("usd") or []
            if named:
                first = named[0]
                y2, m2, d2 = desk["dates"][first["at"]].split("-")
                day2 = "%s %d, %s" % (MON[int(m2) - 1], int(d2), y2)
                check(len(seen.get("off") or []) == len(named) and (seen.get("scale") or []) == ["Readable scale (on)", "Full scale"],
                      "the date far off the scale is drawn broken with its value written (%s), and the scale has its switch %s" % (seen.get("off"), seen.get("scale")))
                check(day2 in (seen.get("totalsNote") or "") and first["largest"][0][0] in (seen.get("totalsNote") or ""), "the note under the chart names it and who made it: %s" % str(seen.get("totalsNote"))[:330])
                page.click("#ftd-scale button[data-scale='totals:full']")
                page.wait_for_timeout(400)
                whole = look(page)
                shots["1b-desk-totals-full-scale"] = page.screenshot(type="jpeg", quality=72)
                check(not whole.get("off") and (whole.get("scale") or []) == ["Readable scale", "Full scale (on)"], "Full scale draws it whole (no broken bar): %s" % whole.get("scale"))
                page.click("#ftd-scale button[data-scale='totals:fit']")
                page.wait_for_timeout(400)
                check(len(look(page).get("off") or []) == len(named), "Readable scale brings the broken bar back")
            else:
                check(not seen.get("off") and not seen.get("scale"), "no date stands off the scale: no broken bar, no switch")
            badges = seen.get("badges")
            for _ in range(12):                     # the site's numbering script comes a moment after the page's own drawing
                if badges and all(badges):
                    break
                page.wait_for_timeout(500)
                badges = look(page).get("badges")
            check(badges == ["§1", "§2", "§3", "§4", "§5", "§6"], "the six sections are numbered in page order: %s" % badges)
            page.click("#ftd-metric button[data-metric='securities']")
            page.wait_for_timeout(300)
            check("securities" in (look(page).get("read") or ""), "the Securities measure redraws the chart")
            check(len(seen.get("tabs") or []) == 10 and seen.get("boardRows") == 15, "ten boards; the first shows fifteen rows (%s): %s" % (seen.get("boardRows"), str(seen.get("boardFirst"))[:110].replace("\t", " | ")))
            empty = []
            for i, name in enumerate(seen.get("tabs") or []):
                page.click("#ftd-board-tabs button:nth-child(%d)" % (i + 1))
                page.wait_for_timeout(200)
                now = look(page)
                if not now.get("boardRows"):
                    empty.append(name)
                r.log("    %-28s %2s rows shown | %s" % (name, now.get("boardRows"), str(now.get("boardFirst"))[:120].replace("\t", " | ").replace("\n", " ")))
            check(not empty, "every board has rows%s" % ("" if not empty else ": empty %s" % empty))
            page.click("#ftd-board-tabs button:nth-child(4)")
            page.evaluate("() => document.getElementById('ftd-board-tabs').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["2-desk-board-of-shares-outstanding"] = page.screenshot(type="jpeg", quality=72)
            page.click("#ftd-board-tabs button:nth-child(1)")
            page.click("#ftd-board-open")
            for _ in range(40):
                now = look(page)
                if "The whole list" in (now.get("boardCount") or ""):
                    break
                page.wait_for_timeout(500)
            check("The whole list" in (now.get("boardCount") or "") and (now.get("boardRows") or 0) > 1000, "Open the whole list: %s rows (%s)" % (format(now.get("boardRows") or 0, ","), str(now.get("boardCount"))[:60].replace("\n", " ")))
            first = now.get("boardFirst")
            page.click("#ftd-board-body th[data-sort='run']")
            page.wait_for_timeout(600)
            turned = look(page).get("boardFirst")
            page.click("#ftd-board-body th[data-sort='run']")
            page.wait_for_timeout(600)
            back = look(page).get("boardFirst")
            check(turned != first and back != turned, "a click on Days in a row sorts by it, a second click turns it over (%s / %s)" % (str(turned)[:40].replace("\t", " "), str(back)[:40].replace("\t", " ")))
            now = look(page)
            check((now.get("allRows") or 0) == 400 and format(desk["table"]["rows"], ",") in (now.get("allTools") or ""), "the whole table is open: 400 rows drawn of %s, with Show all below" % format(desk["table"]["rows"], ","))
            page.fill("#ftd-q", "NVDA")
            page.wait_for_timeout(600)
            now = look(page)
            check(1 <= (now.get("allRows") or 0) <= 40 and "NVDA" in (now.get("allFirst") or ""), "typing NVDA filters the table (%s rows): %s" % (now.get("allRows"), str(now.get("allFirst"))[:110].replace("\t", " | ")))
            page.fill("#ftd-sym-q", "nvda")
            page.click("#ftd-sym-go")
            for _ in range(30):
                now = look(page)
                if now.get("symTiles"):
                    break
                page.wait_for_timeout(500)
            check(now.get("symTiles") == 5 and (now.get("symBars") or 0) > 20 and (now.get("symRows") or 0) > 20 and "NVDA" in (now.get("sym") or ""),
                  "looking up nvda: five tiles, its chart (%s bars) and every reported date (%s rows): %s" % (now.get("symBars"), now.get("symRows"), str(now.get("sym"))[:150].replace("\n", " | ")))
            page.evaluate("() => document.getElementById('ftd-sym-body').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["3-desk-one-symbol"] = page.screenshot(type="jpeg", quality=72)
            check((now.get("notes") or 0) == len(desk["notes"]) and (now.get("wide") or 0) <= 0, "the notes say what a balance is and is not (%s); nothing runs off the side" % now.get("notes"))
            check(not errs, "no script error on the desk%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. on the chart")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto(BASE + "/chart.html?s=NVDA&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-ftd", timeout=60000, state="attached")
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(2500)
            page.mouse.move(800, 3)
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:  # noqa: BLE001
                pass
            page.wait_for_timeout(500)
            bar = look(page, BAR)
            ids = bar.get("ids") or []
            try:
                page.evaluate("() => document.getElementById('btn-ftd').scrollIntoView({ inline: 'center', block: 'nearest' })")
                page.wait_for_timeout(300)
                shots["4-chart-bar"] = page.screenshot(type="jpeg", quality=80, clip={"x": 0, "y": 0, "width": 1600, "height": 240})
            except Exception:  # noqa: BLE001
                pass
            at = ids.index("btn-ftd") if "btn-ftd" in ids else -1
            check(len(ids) == len(set(ids)) == 60 and at > 0 and ids[at - 1:at + 4] == ["btn-bofa", "btn-ftd", "btn-instm", "btn-13f", "btn-ldr"],
                  "the bar has 60 desk buttons, none twice; Fails to deliver stands right before Institutional money: %s" % ids[max(0, at - 1):at + 4])
            ftd = bar.get("ftd") or {}
            check(ftd.get("shown") and "fails to deliver" in (ftd.get("label") or "").lower() and (ftd.get("title") or "").startswith("Fails to deliver"), "the button is shown and named: %s" % ftd.get("label"))   # the bar writes its labels in capitals
            active = page.evaluate("() => window.jhActive")
            page.evaluate("() => document.getElementById('btn-ftd').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(250)
            try:
                page.click("#btn-ftd", timeout=6000)
                how = "a real click"
            except Exception as exc:  # noqa: BLE001
                how = "a scripted click (%s)" % str(exc)[:80]
                page.evaluate("() => document.getElementById('btn-ftd').click()")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            frame = None
            for _ in range(80):
                frame = next((f for f in page.frames if "fails-to-deliver" in (f.url or "")), None)
                if frame:
                    break
                page.wait_for_timeout(250)
            if check(frame is not None, "%s on the button opens the desk in the chart's workspace" % how):
                inside = {}
                for _ in range(40):
                    try:
                        inside = frame.evaluate(DESK)
                    except Exception:  # noqa: BLE001
                        inside = {}
                    if inside.get("tiles") and inside.get("symTiles"):
                        break
                    page.wait_for_timeout(700)
                check(inside.get("tiles") == 7 and (inside.get("bars") or 0) >= len(desk["dates"]), "inside the chart the desk is drawn (tiles %s, bars %s)" % (inside.get("tiles"), inside.get("bars")))
                check(inside.get("symTiles") == 5 and str(active or "").upper() in (inside.get("sym") or ""), "it opens on the chart's own symbol, %s: %s" % (active, str(inside.get("sym"))[:120].replace("\n", " | ")))
            shots["5-chart-desk-open"] = page.screenshot(type="jpeg", quality=60)
            page.click("#wsx", timeout=6000)
            page.wait_for_timeout(500)
            after = look(page, BAR)
            check(len(after.get("ids") or []) == 60 and not page.evaluate("() => document.getElementById('ws-overlay').classList.contains('on')"), "the cross closes the window and the chart's 60 buttons are still there")
            check(not errs, "no script error on the chart%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), as_of=desk["as_of"], securities=h["securities"], buttons=60, screenshots=len(shots))
        if not fails:
            r.ok("the desk works on the live site: %s/fails-to-deliver.html, and the FTD button on %s/chart.html" % (BASE, BASE))


if __name__ == "__main__":
    main()
