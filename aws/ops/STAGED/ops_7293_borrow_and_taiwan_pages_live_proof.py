#!/usr/bin/env python3
"""ops 7293 - read only, re-runnable: the two new pages on the live site, in a real browser.

Khalid, 2026-12-06 23:22 CT: "Give me direct links to view these different data".

  https://justhodl.ai/borrow-cost.html      (data/borrow-desk.json, justhodl-borrow-desk)
  https://justhodl.ai/taiwan-revenue.html   (data/taiwan-revenue.json, justhodl-taiwan-revenue)

1. the site serves both pages and their scripts (the deploy stamps each script's address with its own mark, so a
   page is known by its markup, not by the version written in the repository);
2. each page is opened at a desk width and at a phone's: what it shows is laid beside the engine's own document read
   from the bucket - the counts, every board and its rows, the tabs, the sort, the filter, the chain's companies;
3. screenshots of each travel in this report (SHOT blocks), to be looked at.
Nothing is written; no function is run; no key is read.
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
NAME = "ops_7293_borrow_and_taiwan_pages_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
BORROW = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { status: t('bc-status'), tiles: [...document.querySelectorAll('#bc-tiles .bc-tile')].map(e => e.innerText.replace(/\\n+/g, ' | ')), bands: n('#bc-bands svg rect'),
    series: [...document.querySelectorAll('#bc-series button')].map(b => b.innerText), history: t('bc-history'), dots: n('#bc-history svg circle'),
    tabs: [...document.querySelectorAll('#bc-tabs button')].map(b => b.innerText), on: (document.querySelector('#bc-tabs button.on') || {}).innerText || null, note: t('bc-note'), count: t('bc-count'),
    rows: n('#bc-board tbody tr'), first: (document.querySelector('#bc-board tbody tr') || {}).innerText || null, link: (document.querySelector('#bc-board tbody a') || {}).href || null,
    notes: n('#bc-notes li'), gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    badges: ['s-glance', 's-history', 's-boards', 's-method'].map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return b ? b.textContent : null; }) }; }"""
TAIWAN = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { status: t('tw-status'), tiles: [...document.querySelectorAll('#tw-tiles .tw-tile')].map(e => e.innerText.replace(/\\n+/g, ' | ')), groups: n('#tw-groups svg rect'),
    roles: [...document.querySelectorAll('#tw-roles button')].map(b => b.innerText), count: t('tw-count'), rows: n('#tw-companies tbody tr'), sparks: n('#tw-companies svg.tw-spark'),
    first: (document.querySelector('#tw-companies tbody tr') || {}).innerText || null, filing: (t('tw-filing') || '').slice(0, 400), filers: n('#tw-filing tbody tr'),
    dots: n('#tw-market svg circle'), industries: n('#tw-industries tbody tr'), movers: n('#tw-movers tbody tr'), notes: n('#tw-notes li'),
    gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    badges: ['s-glance', 's-groups', 's-companies', 's-filing', 's-market', 's-industries', 's-movers', 's-method'].map(id => { const b = document.querySelector('.jh-secbadge[data-for="' + id + '"]'); return b ? b.textContent : null; }) }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def comma(v):
    return format(v, ",")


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

        r.heading("ops 7293 - the Borrow cost and Taiwan monthly sales pages on the live site (read only)")
        desk = json.loads(s3.get_object(Bucket=BUCKET, Key="data/borrow-desk.json")["Body"].read())
        tw = json.loads(s3.get_object(Bucket=BUCKET, Key="data/taiwan-revenue.json")["Body"].read())
        boards = {b["key"]: b for b in desk["boards"]}
        r.log("the engines' documents: borrow desk of %s (%s tickers, boards %s); Taiwan %s (%d chain companies, being filed %s)" % (
            desk["day"], comma(desk["market"]["tickers"]), {k: len(b["rows"]) for k, b in boards.items()}, tw["month"], len(tw["chain"]["companies"]), (tw.get("in_progress") or {}).get("month")))

        r.section("1. the site serves the pages")
        want = {"/borrow-cost.html": ['id="bc-host"', "jh-borrow-cost.js", 'data-jh-sec="4"', "table.bc-table th:nth-child(3)"], "/jh-borrow-cost.js": ["JHBorrowCost", "boardHtml", "historySvg"],
                "/taiwan-revenue.html": ['id="tw-host"', "jh-taiwan-revenue.js", 'data-jh-sec="8"', "to the left, in red, a fall", "#tw-companies table.tw-table th:nth-child(3)"], "/jh-taiwan-revenue.js": ["JHTaiwanRevenue", "groupsSvg", "filingHtml"]}
        served = {}
        for _ in range(44):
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
            check(ok, "%s is served" % path)
        if fails:
            raise SystemExit(1)

        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            def look(page, js):
                for _ in range(6):
                    try:
                        return page.evaluate(js)
                    except Exception:  # noqa: BLE001      a navigation in flight: look again
                        page.wait_for_timeout(800)
                return {}

            def top(page, sel):
                page.evaluate("(s) => document.querySelector(s).scrollIntoView({ block: 'start' })", sel)
                page.wait_for_timeout(450)

            def open_page(path, js, ready, width, height, mobile=False):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s%s?t=%d" % (BASE, path, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_timeout(2500)
                seen = {}
                for _ in range(40):
                    seen = look(page, js)
                    if ready(seen):
                        break
                    page.wait_for_timeout(1000)
                return ctx, page, errs, seen

            r.section("2. Borrow cost, at a desk")
            ctx, page, errs, seen = open_page("/borrow-cost.html", BORROW, lambda s: s.get("tiles") and s.get("rows"), 1440, 900)
            r.log("status: %s" % str(seen.get("status"))[:420])
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            m = desk["market"]
            check(comma(m["tickers"]) + " tickers" in (seen.get("status") or "") and "whole table is kept private" in (seen.get("status") or ""), "the status line names the %s tickers and says the whole table is kept private" % comma(m["tickers"]))
            check(len(seen.get("tiles") or []) == 6 and comma(m["over_100"]) in " ".join(seen.get("tiles") or []), "six tiles with the engine's counts: %s" % "; ".join(seen.get("tiles") or [])[:520])
            check(seen.get("bands") == len(desk["bands"]), "a bar for each of the %d fee bands" % len(desk["bands"]))
            check(len(seen.get("series") or []) == 4 and (seen.get("dots") == len(desk["history"]) if len(desk["history"]) > 1 else "line draws from the second" in (seen.get("history") or "")),
                  "session by session: %d session(s) held - %s" % (len(desk["history"]), ("%d points drawn" % seen.get("dots")) if seen.get("dots") else str(seen.get("history"))[:120]))
            top(page, "#s-glance")
            shots["borrow-1-glance"] = page.screenshot(type="jpeg", quality=72)
            check(len(seen.get("tabs") or []) == 4 and seen.get("rows") == len(boards["dearest"]["rows"]) and ("all %d shown" % len(boards["dearest"]["rows"])) == seen.get("count"),
                  "four boards %s; the dearest shows all %d rows; first: %s" % (seen.get("tabs"), len(boards["dearest"]["rows"]), str(seen.get("first"))[:150].replace("\t", " | ")))
            check((seen.get("first") or "").split("\t")[1].strip() == boards["dearest"]["rows"][0][0] and (seen.get("link") or "").endswith("/chart.html?s=" + boards["dearest"]["rows"][0][0]),
                  "its first row is the engine's first (%s) and opens the chart: %s" % (boards["dearest"]["rows"][0][0], seen.get("link")))
            top(page, "#s-boards")
            shots["borrow-2-boards"] = page.screenshot(type="jpeg", quality=72)
            for i, b in enumerate(desk["boards"]):
                page.click("#bc-tabs button:nth-child(%d)" % (i + 1))
                page.wait_for_timeout(300)
                now = look(page, BORROW)
                want_rows = max(1, len(b["rows"]))            # an empty board shows one line saying so
                check(now.get("rows") == want_rows, "%-24s %3d rows on the page, %3d in the document | %s" % (b["title"], now.get("rows") if b["rows"] else 0, len(b["rows"]), str(now.get("note"))[:150]))
            page.click("#bc-tabs button:nth-child(4)")
            page.wait_for_timeout(300)
            page.click("#bc-board th[data-sort='fee']")
            page.wait_for_timeout(300)
            a = look(page, BORROW)
            page.click("#bc-board th[data-sort='fee']")
            page.wait_for_timeout(300)
            b2 = look(page, BORROW)
            fees = sorted((x[3] for x in boards["scarce"]["rows"]), reverse=True)
            check(a.get("first") != b2.get("first") and ("%d%%" % round(fees[0]) if fees[0] >= 100 else "%.2f%%" % fees[0]).replace(",", "") in (a.get("first") or "").replace(",", ""),
                  "a click on Fee a year sorts the scarce board from the dearest (%s), a second click turns it over" % str(a.get("first"))[:90].replace("\t", " | "))
            page.click("#bc-tabs button:nth-child(1)")
            page.wait_for_timeout(300)
            needle = boards["dearest"]["rows"][0][0][:2]
            page.fill("#bc-q", needle.lower())
            page.wait_for_timeout(400)
            f = look(page, BORROW)
            expect = sum(1 for x in boards["dearest"]["rows"] if x[0].startswith(needle) or needle in (x[1] or "").upper())
            check(f.get("rows") == expect and ("%d of %d shown" % (expect, len(boards["dearest"]["rows"]))) == f.get("count"), "typing \"%s\" leaves %d of %d rows" % (needle.lower(), expect, len(boards["dearest"]["rows"])))
            page.fill("#bc-q", "")
            check(seen.get("notes") == 7 and seen.get("wide", 1) <= 0, "seven notes on what it is and is not; the page does not run wider than the window (%s px over)" % seen.get("wide"))
            r.log("section numbers shown: %s" % seen.get("badges"))
            top(page, "#s-method")
            shots["borrow-3-notes"] = page.screenshot(type="jpeg", quality=70)
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("3. Borrow cost, on a phone")
            ctx, page, errs, seen = open_page("/borrow-cost.html", BORROW, lambda s: s.get("tiles") and s.get("rows"), 390, 844, mobile=True)
            check(len(seen.get("tiles") or []) == 6 and seen.get("rows") == len(boards["dearest"]["rows"]) and seen.get("wide", 9) <= 1 and not errs, "six tiles, the whole board, no sideways scroll of the page (%s px), no script error" % seen.get("wide"))
            shots["borrow-4-phone-top"] = page.screenshot(type="jpeg", quality=68)
            top(page, "#s-boards")
            shots["borrow-5-phone-boards"] = page.screenshot(type="jpeg", quality=68)
            ctx.close()

            r.section("4. Taiwan monthly sales, at a desk")
            ch = tw["chain"]
            ctx, page, errs, seen = open_page("/taiwan-revenue.html", TAIWAN, lambda s: s.get("tiles") and s.get("rows"), 1440, 900)
            r.log("status: %s" % str(seen.get("status"))[:420])
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(comma(tw["companies_held"]) + " companies" in (seen.get("status") or "") and "Open Government Data License" in (seen.get("status") or ""), "the status line names the %s companies and the licence" % comma(tw["companies_held"]))
            check(len(seen.get("tiles") or []) == 6 and ("%d of %d" % (ch["pulse"]["growing"], ch["pulse"]["companies"])) in " ".join(seen.get("tiles") or []), "six tiles with the engine's figures: %s" % "; ".join(seen.get("tiles") or [])[:560])
            check(seen.get("groups") == len(ch["groups"]), "a bar for each of the %d parts of the chain" % len(ch["groups"]))
            top(page, "#s-glance")
            shots["taiwan-1-glance"] = page.screenshot(type="jpeg", quality=72)
            check(seen.get("rows") == len(ch["companies"]) and seen.get("sparks") == len(ch["companies"]) and len(seen.get("roles") or []) == len(ch["roles"]) + 1,
                  "every company of the chain is a row with its own line: %d rows, %d lines; first: %s" % (seen.get("rows"), seen.get("sparks"), str(seen.get("first"))[:160].replace("\t", " | ").replace("\n", " ")))
            top(page, "#s-companies")
            shots["taiwan-2-companies"] = page.screenshot(type="jpeg", quality=72)
            role = "Server makers"
            page.click("#tw-roles button:has-text('%s')" % role)
            page.wait_for_timeout(300)
            now = look(page, TAIWAN)
            n_role = sum(1 for c in ch["companies"] if c["role"] == role)
            check(now.get("rows") == n_role and ("%d of %d shown" % (n_role, len(ch["companies"]))) == now.get("count"), "%s: %d of %d rows" % (role, n_role, len(ch["companies"])))
            page.click("#tw-roles button:has-text('All')")
            page.wait_for_timeout(300)
            page.click("#tw-companies th[data-sort='yoy']")
            page.wait_for_timeout(300)
            now = look(page, TAIWAN)
            best = max((c for c in ch["companies"] if c["yoy"] is not None), key=lambda c: c["yoy"])
            check((now.get("first") or "").startswith(best["code"]), "a click on On the year puts the fastest grower first: %s %s" % (best["code"], best["name"]))
            ip = tw.get("in_progress")
            check((seen.get("filers") == len(ip["chain"]) and comma(ip["filed"]) in (seen.get("filing") or "")) if ip else "No month is being filed" in (seen.get("filing") or ""),
                  "the month being filed: %s" % str(seen.get("filing"))[:200].replace("\n", " "))
            top(page, "#s-filing")
            shots["taiwan-3-filing"] = page.screenshot(type="jpeg", quality=72)
            check(seen.get("dots") == sum(1 for y in tw["market"]["yoy"] if y is not None) and seen.get("industries") == len(tw["industries"]) and seen.get("movers") == len(tw["movers"]["up"]) + len(tw["movers"]["down"]),
                  "the market line has a point for each of %s months; %d industries; %d movers" % (seen.get("dots"), seen.get("industries") or 0, seen.get("movers") or 0))
            top(page, "#s-market")
            shots["taiwan-4-market"] = page.screenshot(type="jpeg", quality=72)
            check(seen.get("notes") == 8 and seen.get("wide", 1) <= 0, "eight notes; the page does not run wider than the window (%s px over)" % seen.get("wide"))
            r.log("section numbers shown: %s" % seen.get("badges"))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("5. Taiwan monthly sales, on a phone")
            ctx, page, errs, seen = open_page("/taiwan-revenue.html", TAIWAN, lambda s: s.get("tiles") and s.get("rows"), 390, 844, mobile=True)
            check(len(seen.get("tiles") or []) == 6 and seen.get("rows") == len(ch["companies"]) and seen.get("wide", 9) <= 1 and not errs, "six tiles, every company, no sideways scroll of the page (%s px), no script error" % seen.get("wide"))
            shots["taiwan-5-phone-top"] = page.screenshot(type="jpeg", quality=68)
            top(page, "#s-groups")
            shots["taiwan-6-phone-groups"] = page.screenshot(type="jpeg", quality=68)
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
        if not fails:
            r.ok("both pages work on the live site: %s/borrow-cost.html and %s/taiwan-revenue.html" % (BASE, BASE))
        else:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
