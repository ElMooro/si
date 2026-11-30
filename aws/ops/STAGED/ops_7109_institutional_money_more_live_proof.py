"""ops 7109 - read-only: the three desks added to the Institutional money desk on 2026-11-30, on the live site, in a real
browser. Re-runnable. Nothing is written, nothing is invoked.

  1. what the site serves: the page with its second script, the three engines' documents
  2. Mutual funds & ETFs (N-PORT): the totals against the document; dollars in and out drawn; a board opened whole and
     sorted both ways; every fund fetched by a click
  3. Dark pools (FINRA): the totals; the weeks drawn in a neutral ink; a board opened and sorted; every stock
  4. Stakes & insiders: the counts; new activist stakes; the whole feed
  5. a stock's sheet: its fund holders, its dark-pool weeks, its stakes and insiders beside what was there
  6. every asset class on the look-through tab (once the universe's document carries the classes)
  7. on a phone; and the first three tabs where they were
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7109_institutional_money_more_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE = "https://justhodl.ai"
STOCK = "NVDA"
FIRST_TABS = ["Institutions · 13F", "ETF flows", "ETF holdings · look-through"]
NEW_TABS = ["Mutual funds & ETFs · N-PORT", "Dark pools · FINRA", "Stakes & insiders · 13D / 13G / Form 4"]
PICS = """() => [...document.querySelectorAll('.im-pic')].map(p => ({ head: ((p.previousElementSibling && /H2/.test(p.previousElementSibling.tagName) ? p.previousElementSibling.textContent : (p.querySelector('h3') || {}).textContent) || '').replace(/\\s+/g, ' ').trim().slice(0, 60),
  rects: p.querySelectorAll('svg rect').length, solid: [...p.querySelectorAll('svg rect')].filter(r => (r.getAttribute('fill') || '').toLowerCase() === '#3987e5').length,
  hatched: [...p.querySelectorAll('svg rect')].filter(r => /^url\\(/.test(r.getAttribute('fill') || '')).length, neutral: [...p.querySelectorAll('svg rect')].filter(r => (r.getAttribute('fill') || '').toLowerCase() === '#8b96ab').length }))"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    import boto3
    from ops_report import report
    A, P = load("ops_6846"), load("ops_7081")
    fetch, money, near, VIEW, GRID, UA = P.fetch, P.money, P.near, P.VIEW, P.GRID, P.UA
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def say(text, width=1600):
            r.log(str(text)[:width])

        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        def doc_of(key):
            try:
                return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
            except Exception:                    # noqa: BLE001
                return None

        r.heading("7109 - the three desks added beside the first three, on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        H, D, O, U = doc_of("data/fund-owners.json"), doc_of("data/dark-pool-weekly.json"), doc_of("data/ownership-feed.json"), doc_of("data/etf-universe.json")
        for name, d in (("fund owners", H), ("dark pools", D), ("stakes and insiders", O)):
            check(d is not None, "%s: the document is in the bucket, generated %s" % (name, d and d.get("generated_at")))
        if fails:
            r.kv(failed_checks=len(fails))
            raise SystemExit(1)

        r.section("1. What the site serves")
        html, waited = "", 0
        for _ in range(48):                      # the pages build takes minutes to reach the edge
            try:
                html = fetch(BASE + "/institutional-money.html?x=%d" % (time.time() * 1000))
            except Exception as exc:             # noqa: BLE001
                say("not served yet (%s)" % str(exc)[:100])
            if "/jh-institutional-money-more.js" in html:
                break
            time.sleep(15)
            waited += 15
        more = re.findall(r'<script[^>]*src="(/jh-institutional-money-more\.js[^"]*)"', html)
        main_js = re.findall(r'<script[^>]*src="(/jh-institutional-money\.js[^"]*)"', html)
        check(len(more) == 1 and len(main_js) == 1 and html.index(main_js[0]) < html.index(more[0]) < html.index("JHInstitutionalMoney.mount(window)"),
              "the page is served (after %d s) with its second script %s after the first %s and before the desk is mounted" % (waited, more, main_js))
        script = fetch(BASE + more[0]) if more else ""
        check("jh-reskin-skip" in script and "#8b96ab" in script and "addTab" in script, "the second script as served kept its neutral ink (%d bytes): the site build did not recolour it" % len(script))
        for key, d in (("data/fund-owners.json", H), ("data/dark-pool-weekly.json", D), ("data/ownership-feed.json", O)):
            served = json.loads(fetch(BASE + "/" + key + "?t=%d" % (time.time() * 1000)))
            check(served.get("generated_at") == d["generated_at"], "the site hands out %s of %s" % (key, served.get("generated_at")))

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA, accept_downloads=True)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto(BASE + "/institutional-money.html?x=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector(".im-tabs", timeout=60000)
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            check(v["tabs"] == FIRST_TABS + NEW_TABS and v["on"] == ["Institutions · 13F"], "six tabs: the first three where they were, three after them: %s; the desk opens on %s" % (v["tabs"], v["on"]))

            def grid_test(gid, doc_rows, sort_label, key_of, title):
                """A card shows a few rows, opens whole, and sorts both ways on a column."""
                g0 = page.evaluate(GRID, gid)
                page.click('[data-im-toggle="%s"]' % gid)
                page.wait_for_timeout(300)
                g1 = page.evaluate(GRID, gid)
                j = [i for i, h in enumerate(g1["head"]) if h[0].replace("▼", "").replace("▲", "").strip() == sort_label][0]
                page.click('[data-im-sort="%s"][data-j="%d"]' % (gid, j))
                page.wait_for_timeout(250)
                g2 = page.evaluate(GRID, gid)
                page.click('[data-im-sort="%s"][data-j="%d"]' % (gid, j))
                page.wait_for_timeout(250)
                g3 = page.evaluate(GRID, gid)
                vals = [key_of(x) for x in doc_rows if key_of(x) is not None]
                check(g0 and not g0["open"] and g0["rows"] == min(8, len(doc_rows)) and g1["open"] and g1["rows"] == min(250, len(doc_rows)) and {g2["head"][j][1], g3["head"][j][1]} == {"descending", "ascending"},
                      "\"%s\" showed %d rows; a click opened all %d; a click on \"%s\" sorts it one way (first %s: %s), a second click the other (first %s: %s); the document's largest %s, smallest %s" % (
                          title, g0["rows"], g1["rows"], sort_label, g2["first"][0][0], g2["first"][0][j], g3["first"][0][0], g3["first"][0][j], max(vals), min(vals)))
                page.click('[data-im-toggle="%s"]' % gid)
                page.wait_for_timeout(150)

            r.section("2. Mutual funds & ETFs (N-PORT)")
            page.click('.im-tab[data-im-tab="funds"]')
            page.wait_for_selector('[data-im-grid="n-kind"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            t = H["totals"]
            tiles = " | ".join(v["tiles"])
            say("as of: %s" % v["asof"])
            say("tiles: %s" % v["tiles"])
            check("tab=funds" in page.url and v["on"] == [NEW_TABS[0]] and format(t["funds"], ",") in tiles and near(tiles, money(t["sales"])) and near(tiles, money(t["redeem"])) and near(tiles, money(t["flow"], True)),
                  "the totals on the page are the document's: %s funds, %s sold to investors, %s redeemed, new money %s" % (format(t["funds"], ","), money(t["sales"]), money(t["redeem"]), money(t["flow"], True)))
            pics = page.evaluate(PICS)
            say("pictures: %s" % pics)
            full = [m for m in H["months"] if m["full"]]
            first = pics[0] if pics else {}
            check(len(pics) >= 3 and first.get("solid") == len(full) and first.get("hatched") == len(full) and v["wide"] <= 1 and not v["bad"] and not errs,
                  "dollars in and out, month by month: %d solid bars (sold to investors) and %d hatched (redeemed) for the %d months nine funds in ten have reported; %d pictures; nothing overflows; no page error %s" % (
                      first.get("solid", 0), first.get("hatched", 0), len(full), len(pics), errs[:2]))
            neutral = [x for x in pics if x["neutral"]]
            check(bool(neutral) and neutral[0]["neutral"] == len([g for g in H["holdings"] if g["val"] > 0]) and neutral[0]["hatched"] == 0, "what funds hold by asset class: %d bars in a neutral ink, one an asset class" % (neutral[0]["neutral"] if neutral else 0))
            shots["1-funds"] = page.screenshot(type="jpeg", quality=58)
            grid_test("n-b", H["boards"]["bought"], "Funds", lambda x: x["funds"], "Bought most")
            page.evaluate("() => document.querySelector('[data-im-grid=\"n-hold\"]').scrollIntoView({block: 'center'})")
            page.wait_for_timeout(250)
            shots["1b-funds-classes"] = page.screenshot(type="jpeg", quality=55)
            page.click('[data-im-load="n-allf"]')
            page.wait_for_selector('[data-im-grid="n-allf"]', timeout=45000)
            page.wait_for_timeout(500)
            ga = page.evaluate(GRID, "n-allf")
            check(ga["open"] and format(t["funds"], ",") in ga["count"] and ga["rows"] == 250, "a click fetched every fund: %s; %d rows drawn, \"%s\"" % (ga["count"], ga["rows"], ga["more"]))
            page.evaluate("() => document.querySelector('[data-im-grid=\"n-fi\"]').scrollIntoView({block: 'start'})")
            page.wait_for_timeout(250)
            shots["1c-funds-flows"] = page.screenshot(type="jpeg", quality=55)

            r.section("3. Dark pools (FINRA)")
            page.click('.im-tab[data-im-tab="dark"]')
            page.wait_for_selector('[data-im-grid="d-big"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            last = D["totals"][-1]
            tiles = " | ".join(v["tiles"])
            say("as of: %s" % v["asof"])
            say("tiles: %s" % v["tiles"])
            check("tab=dark" in page.url and near(tiles, money(last[1])) and near(tiles, money(last[2])) and ("%.1f%%" % last[6]) in tiles,
                  "the totals on the page are the document's newest whole week (%s): %s in dark pools, %s other off-exchange, %.1f%% of all dollars traded" % (last[0], money(last[1]), money(last[2]), last[6]))
            pics = page.evaluate(PICS)
            check(pics and pics[0]["neutral"] == len(D["totals"]) and pics[0]["solid"] == 0 and pics[0]["hatched"] == 0 and v["wide"] <= 1 and not v["bad"] and not errs,
                  "dark pools week by week: %d bars for %d weeks, in a neutral ink - dollars traded carry no side - and none in the money-in or money-out colours" % (pics[0]["neutral"] if pics else 0, len(D["totals"])))
            shots["2-dark"] = page.screenshot(type="jpeg", quality=58)
            grid_test("d-big", D["boards"]["largest"], "Of its volume", lambda x: x["ats_pct"], "Most dollars in dark pools")
            page.click('[data-im-load="d-all"]')
            page.wait_for_selector('[data-im-grid="d-all"]', timeout=45000)
            page.wait_for_timeout(500)
            ga = page.evaluate(GRID, "d-all")
            check(ga["open"] and format(D["stocks"], ",") in ga["count"], "a click fetched every listed stock: %s" % ga["count"])
            page.evaluate("() => document.querySelector('[data-im-grid=\"d-ven\"]').scrollIntoView({block: 'center'})")
            page.wait_for_timeout(250)
            shots["2b-dark-venues"] = page.screenshot(type="jpeg", quality=55)

            r.section("4. Stakes & insiders")
            page.click('.im-tab[data-im-tab="stakes"]')
            page.wait_for_selector('[data-im-grid="o-na"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            c = O["counts"]
            tiles = " | ".join(v["tiles"])
            say("as of: %s" % v["asof"])
            say("tiles: %s" % v["tiles"])
            check("tab=stakes" in page.url and format(c["by_what"].get("new activist stake", 0), ",") in tiles and near(tiles, money(c["insider_bought"])) and near(tiles, money(c["insider_sold"])),
                  "the counts on the page are the document's: %s new activist stakes, insiders bought %s and sold %s" % (c["by_what"].get("new activist stake", 0), money(c["insider_bought"]), money(c["insider_sold"])))
            g = page.evaluate(GRID, "o-na")
            top = O["boards"]["new_activist"][0]
            check(g and g["rows"] >= 1 and top["filer"][:20] in " ".join(g["first"][0]), "the newest new activist stake is the document's: %s, %s%% of %s" % (top["filer"][:40], top["pct"], top["company"][:40]))
            pics = page.evaluate(PICS)
            check(len(pics) >= 2 and pics[0]["solid"] + pics[0]["hatched"] >= 5 and v["wide"] <= 1 and not v["bad"] and not errs, "insiders day by day: %d days of net buying (solid) and %d of net selling (hatched); %d pictures" % (
                pics[0]["solid"] if pics else 0, pics[0]["hatched"] if pics else 0, len(pics)))
            shots["3-stakes"] = page.screenshot(type="jpeg", quality=58)
            grid_test("o-ib", O["boards"]["insider_buys"], "Dollars", lambda x: x["usd"], "Largest purchases")
            page.click('[data-im-load="o-all"]')
            page.wait_for_selector('[data-im-grid="o-all"]', timeout=45000)
            page.wait_for_timeout(500)
            ga, gi = page.evaluate(GRID, "o-all"), page.evaluate(GRID, "o-alli")
            check(ga["open"] and format(c["stake_filings"], ",") in ga["count"] and gi and format(c["insider_buys"] + c["insider_sells"], ",") in gi["count"], "a click fetched the whole feed: %s; %s" % (ga["count"], gi and gi["count"]))
            page.evaluate("() => document.querySelector('[data-im-grid=\"o-up\"]').scrollIntoView({block: 'start'})")
            page.wait_for_timeout(250)
            shots["3b-stakes-lists"] = page.screenshot(type="jpeg", quality=55)

            r.section("5. A stock's sheet")
            page.fill("#im-ticker", STOCK.lower())
            page.click('#im-find button[type="submit"]')
            page.wait_for_selector('[data-im-grid="nt-h-%s"]' % STOCK, timeout=45000)
            page.wait_for_timeout(900)
            v = page.evaluate(VIEW)
            say("sheet: %s | parts %s" % (v["sheet"], v["parts"]))
            FT, DT, OT = doc_of("data/fund-owners/t/%s.json" % STOCK), doc_of("data/dark-pool-weekly/t/%s.json" % STOCK), doc_of("data/ownership-feed/t/%s.json" % STOCK)
            parts = " | ".join(v["parts"])
            check("Institutions · 13F managers" in parts and "Registered funds · mutual funds and ETFs" in parts and "Dark pools and off-exchange trading" in parts and (OT is None or "Stakes and insiders" in parts),
                  "%s's sheet keeps what it had and gains its registered funds, its dark-pool weeks%s" % (STOCK, " and its stakes and insiders" if OT else " (no stake filing or insider trade on file for it)"))
            gh = page.evaluate(GRID, "nt-h-%s" % STOCK)
            tiles = " | ".join(v["tiles"])
            check(gh and gh["first"][0][0] == FT["holders"][0][0] and format(FT["summary"]["funds"], ",") in tiles and near(tiles, money(DT["ats"])),
                  "its largest fund holder is the document's (%s), %s funds hold it, %s traded in dark pools in the week of %s" % (FT["holders"][0][0][:40], format(FT["summary"]["funds"], ","), money(DT["ats"]), DT["wk"]))
            page.evaluate("() => { const h = [...document.querySelectorAll('.im-part')].find(e => /Registered funds/.test(e.textContent)); if (h) h.scrollIntoView({block: 'start'}); }")
            page.wait_for_timeout(300)
            shots["4-stock-funds"] = page.screenshot(type="jpeg", quality=55)
            page.evaluate("() => { const h = [...document.querySelectorAll('.im-part')].find(e => /Dark pools/.test(e.textContent)); if (h) h.scrollIntoView({block: 'start'}); }")
            page.wait_for_timeout(300)
            shots["4b-stock-dark"] = page.screenshot(type="jpeg", quality=55)
            page.click('[data-im-back]')
            page.wait_for_timeout(400)

            r.section("6. Every asset class on the look-through tab")
            page.click('.im-tab[data-im-tab="look"]')
            page.wait_for_timeout(900)
            classes = ((U or {}).get("lookthrough") or {}).get("classes") or []
            gl = page.evaluate(GRID, "l-cls")
            if classes:
                check(gl is not None and gl["rows"] >= min(8, len(classes)) and any(row[0] == "Treasuries" for row in gl["first"] + gl["last"]) or (gl and gl["rows"] >= 5),
                      "the look-through tab lists %d asset classes line by line; first rows %s" % (len(classes), gl and [row[:2] for row in gl["first"]]))
                page.evaluate("() => document.querySelector('[data-im-grid=\"l-cls\"]').scrollIntoView({block: 'center'})")
                page.wait_for_timeout(250)
                shots["5-asset-classes"] = page.screenshot(type="jpeg", quality=55)
            else:
                say("the universe's document of %s does not carry the classes yet (its 1.1.0 has not run): nothing is shown, as built" % (U or {}).get("generated_at"))
                check(gl is None, "nothing is drawn for asset classes until the document carries them")

            r.section("7. On a phone; the first three tabs")
            phone = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=UA, device_scale_factor=2)
            pp = phone.new_page()
            perrs = []
            pp.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            for tab, gid in (("funds", "n-kind"), ("dark", "d-big"), ("stakes", "o-na")):
                pp.goto(BASE + "/institutional-money.html?tab=%s&x=%d" % (tab, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                pp.wait_for_selector('[data-im-grid="%s"]' % gid, timeout=60000)
                pp.wait_for_timeout(700)
                pv = pp.evaluate(VIEW)
                check(pv["wide"] <= 1 and len(pv["tabs"]) == 6 and len(pv["tiles"]) >= 5 and not pv["bad"] and not perrs, "390 px wide, %s by its address: nothing runs off the screen (%d px), %d tiles; no page error %s" % (
                    tab, pv["wide"], len(pv["tiles"]), perrs[:2]))
                shots["6-phone-%s" % tab] = pp.screenshot(type="jpeg", quality=50)
            phone.close()
            page.click('.im-tab[data-im-tab="institutions"]')
            page.wait_for_timeout(600)
            v = page.evaluate(VIEW)
            check(v["on"] == ["Institutions · 13F"] and len(v["tiles"]) >= 6 and "tab=" not in page.url, "a click on the first tab shows the institutions as before: %d tiles, %d cards" % (len(v["tiles"]), v["cards"]))
            ctx.close()
            browser.close()

        for k in sorted(shots):
            img = shots[k]
            b64 = base64.b64encode(img).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), shots=len(shots), funds=H["totals"]["funds"], dark_week=json.dumps(D["as_of"]), stakes_as_of=json.dumps(O["as_of"]))
        if fails:
            raise SystemExit(1)
        r.ok("the three desks are live beside the first three; %d pictures taken" % len(shots))


if __name__ == "__main__":
    main()
