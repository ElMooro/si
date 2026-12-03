#!/usr/bin/env python3
"""ops 7233 - read only, re-runnable: the Share Flows desk on the live site, in a real browser.

Khalid, 2026-12-03: "rebuild share flows".

  1. the site serves the desk's page and script, and the recorded research page links to it
  2. the desk: the status line, the tiles, the reads bar and its legend, the flags, every board, a board opened whole,
     sorting, every company with its filter, a read picked from the legend, one company looked up (tiles, the cash
     chart), nothing off the side, sections numbered in page order
  3. the recorded research page still opens as it did and its new link leads to the desk
  4. no script error anywhere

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
NAME = "ops_7233_share_flows_desk_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
DESK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { status: t('sfd-status'), tiles: [...document.querySelectorAll('#sfd-glance .sfd-tile')].map(e => e.innerText.replace(/\\n+/g, ' | ')), segs: n('#sfd-reads svg rect'),
    legend: [...document.querySelectorAll('#sfd-reads .sfd-leg')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()), flags: [...document.querySelectorAll('#sfd-flags .sfd-leg')].map(e => e.innerText.replace(/\\s+/g, ' ').trim()),
    tabs: [...document.querySelectorAll('#sfd-board-tabs button')].map(b => b.innerText), boardRows: n('#sfd-board-body tbody tr'), boardCount: t('sfd-board-tools'),
    boardFirst: (document.querySelector('#sfd-board-body tbody tr') || {}).innerText || null, note: t('sfd-board-note'),
    allRows: n('#sfd-all-body tbody tr'), allTools: t('sfd-all-tools'), allFirst: (document.querySelector('#sfd-all-body tbody tr') || {}).innerText || null,
    allReads: [...new Set([...document.querySelectorAll('#sfd-all-body tbody tr td:nth-child(3)')].map(e => e.innerText.trim()))],
    sym: t('sfd-sym-body'), symTiles: n('#sfd-sym-body .sfd-tile'), cashBars: n('#sfd-sym-body svg.sfd-cash rect'), kv: n('#sfd-sym-body .sfd-kv span'),
    notes: n('#sfd-notes li'), gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    badges: ['s-symbol', 's-glance', 's-boards', 's-all', 's-method'].map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return b ? b.textContent : null; }) }; }"""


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

        r.heading("ops 7233 - the Share Flows desk on the live site (read only)")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/share-flows-desk.json")["Body"].read())
        h = desk["headline"]
        y, m, d = desk["price_day"].split("-")
        price_day = "%s %d, %s" % (MON[int(m) - 1], int(d), y)
        r.log("the engine's document: %s companies, price day %s, generated %s" % (format(h["companies"], ","), desk["price_day"], desk["generated_at"][:19]))

        r.section("1. the site serves the desk")
        want = {"/share-flows-desk.html": ['id="sfd-host"', "jh-share-flows-desk.js", 'data-jh-sec="5"'], "/jh-share-flows-desk.js": ["JHShareFlowsDesk", "boardRows", "cashSvg"],
                "/share-flows.html": ['href="/share-flows-desk.html"', "jh-capital-structure-research.js"]}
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

            def look(page):
                for _ in range(6):
                    try:
                        return page.evaluate(DESK)
                    except Exception:  # noqa: BLE001      a navigation in flight: look again
                        page.wait_for_timeout(800)
                return {}

            def top(page, sel):
                page.evaluate("(s) => document.querySelector(s).scrollIntoView({ block: 'start' })", sel)
                page.wait_for_timeout(450)

            r.section("2. the desk")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/share-flows-desk.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(3000)
            seen = {}
            for _ in range(40):
                seen = look(page)
                if seen.get("tiles") and seen.get("boardRows"):
                    break
                page.wait_for_timeout(1000)
            r.log("status: %s" % str(seen.get("status"))[:400])
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(price_day in (seen.get("status") or "") and format(h["companies"], ",") in (seen.get("status") or ""), "the status line names the price day %s and the %s companies" % (price_day, format(h["companies"], ",")))
            check(len(seen.get("tiles") or []) == 7, "seven tiles: %s" % "; ".join(seen.get("tiles") or [])[:420])
            check(seen.get("segs") == sum(1 for v in h["reads"].values() if v) and len(seen.get("legend") or []) == 6, "the reads bar has a segment for each read with companies (%s) and a legend of six: %s" % (seen.get("segs"), seen.get("legend")))
            check(len(seen.get("flags") or []) == 5, "five flags with their counts: %s" % seen.get("flags"))
            top(page, "#s-glance")
            shots["1-glance"] = page.screenshot(type="jpeg", quality=72)
            check(len(seen.get("tabs") or []) == 8 and seen.get("boardRows") == 15, "eight boards; the first shows fifteen rows: %s" % str(seen.get("boardFirst"))[:150].replace("\t", " | "))
            empty, widest = [], [0, 0, ""]
            for i, name in enumerate(seen.get("tabs") or []):
                page.click("#sfd-board-tabs button:nth-child(%d)" % (i + 1))
                page.wait_for_timeout(250)
                now = look(page)
                fits = page.evaluate("() => { const b = document.getElementById('sfd-board-body'); return [b.scrollWidth, b.clientWidth]; }")
                if fits[0] - fits[1] > widest[0] - widest[1] or not widest[2]:
                    widest = [fits[0], fits[1], name]
                if not now.get("boardRows"):
                    empty.append(name)
                r.log("    %-30s %2s rows shown | %s" % (name, now.get("boardRows"), str(now.get("boardFirst"))[:170].replace("\t", " | ").replace("\n", " ")))
                if i in (0, 5, 7):
                    top(page, "#s-boards")
                    shots["2-board-%d" % (i + 1)] = page.screenshot(type="jpeg", quality=70)
            check(not empty, "every board has rows%s" % ("" if not empty else ": empty %s" % empty))
            check(widest[0] <= widest[1] + 1, "every board's table fits its frame at 1440 px, the Flags column included (the widest, %s: %s of %s px)" % (widest[2], widest[0], widest[1]))
            page.click("#sfd-board-tabs button:nth-child(1)")
            page.click("#sfd-board-open")
            now = {}
            for _ in range(40):
                now = look(page)
                if "The whole list" in (now.get("boardCount") or ""):
                    break
                page.wait_for_timeout(500)
            check("The whole list" in (now.get("boardCount") or "") and (now.get("boardRows") or 0) > 60, "Open the whole list: %s rows (%s)" % (format(now.get("boardRows") or 0, ","), str(now.get("boardCount"))[:60].replace("\n", " ")))
            first = now.get("boardFirst")
            page.click("#sfd-board-body th[data-sort='market_cap']")
            page.wait_for_timeout(600)
            turned = look(page).get("boardFirst")
            page.click("#sfd-board-body th[data-sort='market_cap']")
            page.wait_for_timeout(600)
            back = look(page).get("boardFirst")
            check(turned != first and back != turned, "a click on Market value sorts by it, a second click turns it over (%s / %s)" % (str(turned)[:30].replace("\t", " "), str(back)[:30].replace("\t", " ")))
            now = look(page)
            check((now.get("allRows") or 0) == 400 and format(desk["table"]["rows"], ",") in (now.get("allTools") or ""), "every company is open: 400 rows drawn of %s, with Show all below" % format(desk["table"]["rows"], ","))
            page.fill("#sfd-q", "apple")
            page.wait_for_timeout(600)
            now = look(page)
            check(1 <= (now.get("allRows") or 0) <= 30 and "Apple" in (now.get("allFirst") or ""), "typing apple filters by name (%s rows): %s" % (now.get("allRows"), str(now.get("allFirst"))[:130].replace("\t", " | ")))
            page.fill("#sfd-q", "")
            page.wait_for_timeout(300)
            page.click("#sfd-reads .sfd-leg[data-read='EXTREME_DILUTION']")
            page.wait_for_timeout(1200)
            now = look(page)
            check(now.get("allReads") == ["Extreme dilution"] and (now.get("allRows") or 0) > 50, "clicking Extreme dilution in the legend lists only those companies (%s rows drawn; reads shown %s)" % (now.get("allRows"), now.get("allReads")))
            top(page, "#s-all")
            shots["3-every-company-extreme"] = page.screenshot(type="jpeg", quality=70)
            page.fill("#sfd-sym-q", "aapl")
            page.click("#sfd-sym-go")
            for _ in range(30):
                now = look(page)
                if now.get("symTiles"):
                    break
                page.wait_for_timeout(500)
            check(now.get("symTiles") == 6 and (now.get("cashBars") or 0) >= 3 and (now.get("kv") or 0) == 6 and "AAPL" in (now.get("sym") or "") and "Apple" in (now.get("sym") or ""),
                  "looking up aapl: six tiles, the cash chart (%s bars), its facts: %s" % (now.get("cashBars"), str(now.get("sym"))[:330].replace("\n", " | ")))
            top(page, "#s-symbol")
            shots["4-one-company"] = page.screenshot(type="jpeg", quality=74)
            page.fill("#sfd-sym-q", "zzzzzz")
            page.click("#sfd-sym-go")
            page.wait_for_timeout(500)
            check("is not on the desk" in (look(page).get("sym") or ""), "a symbol the desk does not cover says so")
            badges = look(page).get("badges")
            for _ in range(12):
                if badges and all(badges):
                    break
                page.wait_for_timeout(500)
                badges = look(page).get("badges")
            now = look(page)
            check(badges == ["§1", "§2", "§3", "§4", "§5"], "the five sections are numbered in page order: %s" % badges)
            check((now.get("notes") or 0) >= len(desk["notes"]) + 6 and (now.get("wide") or 0) <= 0, "the notes and the rules are written out (%s lines); nothing runs off the side" % now.get("notes"))
            top(page, "#s-method")
            shots["5-what-this-is"] = page.screenshot(type="jpeg", quality=70)
            check(not errs, "no script error on the desk%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. the recorded research page")
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto("%s/share-flows.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_timeout(4000)
            old = {}
            for _ in range(6):
                try:
                    old = page.evaluate("() => ({ h1: (document.querySelector('h1') || {}).innerText, link: !!document.querySelector('a[href=\"/share-flows-desk.html\"]'), status: (document.getElementById('research-status') || {}).innerText })")
                    break
                except Exception:  # noqa: BLE001
                    page.wait_for_timeout(800)
            check("Capital structure" in (old.get("h1") or "") and old.get("link"), "the research page is as it was (\"%s\"; its status: %s) and carries the link to the desk" % (old.get("h1"), str(old.get("status"))[:110]))
            page.click("a[href='/share-flows-desk.html']")
            page.wait_for_timeout(3500)
            check("share-flows-desk" in page.url, "the link leads to the desk (%s)" % page.url.split("?")[0])
            check(not errs, "no script error on the research page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), companies=h["companies"], price_day=desk["price_day"], screenshots=len(shots))
        if not fails:
            r.ok("the desk works on the live site: %s/share-flows-desk.html" % BASE)


if __name__ == "__main__":
    main()
