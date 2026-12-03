"""ops 7081 - read-only: the Institutional money desk on the live site, in a real browser. Re-runnable.
Nothing is written, nothing is invoked.

  1. what the site serves: the page, its script, the engines' documents
  2. Institutions: the totals against the document in the bucket; a board opened whole, sorted both ways, searched, saved
  3. the whole table of every security, fetched by a click
  4. the ticker box: a stock's sheet (holders, buyers, sellers, quarters, the funds that hold it), then a manager's
  5. a fund's sheet: its flows day by day, its holdings, the institutions that hold the fund
  6. ETF flows and look-through: totals against the document, a board opened and sorted, every fund
  7. on a phone
  8. chart.html: the button, the desk opened inside the chart by a real click, the chart's own symbol offered, and a
     ticker sent back to the chart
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
NAME = "ops_7081_institutional_money_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MINUS = "−"
STOCK, FUND = "NVDA", "IVV"
FIRST_TABS = ["Institutions · 13F", "ETF flows", "ETF holdings · look-through"]        # three more stand after them since 2026-11-30 (ops 7109 proves those)
REHEARSAL, FIXTURES = os.environ.get("IM_PROOF_REHEARSAL"), os.environ.get("IM_PROOF_FX")      # a local copy of the site and of the documents: no chart, no bucket
if REHEARSAL:
    BASE = REHEARSAL
VIEW = """() => {
  const all = (s) => [...document.querySelectorAll(s)], tx = (e) => (e.textContent || '').replace(/\\s+/g, ' ').trim();      // textContent: what is written, not what a style upper-cases
  return { tabs: all('.im-tab').map(tx), on: all('.im-tab.on').map(tx), asof: tx(document.querySelector('.im-asof') || document.createElement('i')), tiles: all('.im-tile').map(t => [...t.children].map(tx).join(' / ')), cards: all('.im-card').length,
    titles: all('.im-card > .im-cardhead .im-title').map(e => (e.firstChild ? e.firstChild.textContent : '').replace(/\\s+/g, ' ').trim()), pics: all('svg.im-svg').length, hatched: all('svg.im-svg rect').filter(r => /^url\\(/.test(r.getAttribute('fill') || '')).length,
    solid: all('svg.im-svg rect').filter(r => (r.getAttribute('fill') || '').toLowerCase() === '#3987e5').length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    sheet: document.querySelector('h2.im-sheet') ? tx(document.querySelector('h2.im-sheet')) : null, parts: all('.im-part').map(tx), badges: all('.jh-secbadge').length, bad: /NaN|undefined|\\[object/.test(document.getElementById('im-view').textContent) };
}"""
GRID = """(id) => { const g = document.querySelector('[data-im-grid="' + id + '"]'); if (!g) return null;
  const tx = (e) => (e.textContent || '').replace(/\\s+/g, ' ').trim();
  return { open: g.classList.contains('open'), rows: g.querySelectorAll('tbody tr').length, head: [...g.querySelectorAll('thead th')].map(th => [tx(th), th.getAttribute('aria-sort')]),
    first: [...g.querySelectorAll('tbody tr')].slice(0, 3).map(tr => [...tr.children].map(tx)), last: [...g.querySelectorAll('tbody tr')].slice(-1).map(tr => [...tr.children].map(tx)),
    count: g.querySelector('.im-count') ? tx(g.querySelector('.im-count')) : '', n: g.querySelector('.im-n') ? tx(g.querySelector('.im-n')) : '', more: g.querySelector('[data-im-more]') ? tx(g.querySelector('[data-im-more]')) : '' }; }"""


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


def compact(v):
    a = abs(v)
    if a >= 1e12:
        return "%.2fT" % (a / 1e12)
    if a >= 1e9:
        return ("%.0fB" if a >= 1e11 else "%.1fB" if a >= 1e10 else "%.2fB") % (a / 1e9)
    if a >= 1e6:
        return ("%.0fM" if a >= 1e8 else "%.1fM") % (a / 1e6)
    if a >= 1e3:
        return ("%.0fK" if a >= 1e5 else "%.1fK") % (a / 1e3)
    return "%d" % round(a)


def money(v, signed=False):
    return (MINUS if v < 0 else "+" if signed and v > 0 else "") + "$" + compact(v)


def near(text, want):
    """The page rounds half away from zero in JS, Python rounds half to even: a figure may differ in its last digit."""
    if want in text:
        return True
    m = re.match(r"^(.*?)(\d+(?:\.\d+)?)([TBMK]?)$", want)
    if not m:
        return False
    num = m.group(2)
    step = 10 ** -(len(num.split(".")[1]) if "." in num else 0)
    return any((m.group(1) + (("%%.%df" % (len(num.split(".")[1]) if "." in num else 0)) % (float(num) + d)) + m.group(3)) in text for d in (-step, step))


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = None if REHEARSAL else boto3.client("s3", region_name=REGION)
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

        def doc_of(key):
            if REHEARSAL:
                return json.loads((Path(FIXTURES) / key.replace("/", "__")).read_text(encoding="utf-8"))
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        r.heading("7081 - Institutional money on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        H, U = doc_of("data/institutions.json"), doc_of("data/etf-universe.json")
        ST, FU = doc_of("data/institutions/stocks.json"), doc_of("data/etf-universe/funds.json")
        T, S, F = doc_of("data/institutions/t/%s.json" % STOCK), doc_of("data/etf-universe/s/%s.json" % STOCK), doc_of("data/etf-universe/f/%s.json" % FUND)
        TF = doc_of("data/institutions/t/%s.json" % FUND)
        say("in the bucket: institutions %s against %s, generated %s (%d managers); funds as of %s, generated %s (%d funds)" % (
            H["period"], H["prior"], H["generated_at"], H["totals"]["managers"], U["as_of"], U["generated_at"], U["totals"]["funds"]))

        r.section("1. What the site serves")
        html, chart, waited = "", "", 0
        for _ in range(1 if REHEARSAL else 48):  # the pages build takes minutes to reach the edge: wait for it, up to twelve minutes
            try:
                html = fetch(BASE + "/institutional-money.html?x=%d" % (time.time() * 1000))
                chart = fetch(BASE + "/chart.html?t=%d" % (time.time() * 1000))
            except Exception as exc:            # noqa: BLE001
                say("not served yet (%s)" % str(exc)[:100])
            if 'id="im-view"' in html and 'id="im-from-chart"' in html and "&im=20261130&" in chart:
                named = re.findall(r'<script[^>]*src="(/jh-institutional-money\.js[^"]*)"', html)
                if named and "askedSymbol" in fetch(BASE + named[0]):      # the script since an address's ?t= is told from a cache stamp
                    break
            time.sleep(15)
            waited += 15
        src = re.findall(r'<script[^>]*src="(/jh-institutional-money\.js[^"]*)"', html)
        check('id="im-view"' in html and len(src) == 1 and "&im=20261130&" in chart, "the page is served (after %d s) and names its script at %s; chart.html carries the new cache tag" % (waited, src))
        script = fetch(BASE + src[0]) if src else ""
        check("jh-reskin-skip" in script and "JHInstitutionalMoney" in script and "#3987e5" in script and "#d95926" in script and "chartSymbol" in script,
              "the script as served kept its data colours (%d bytes): the site build did not recolour it" % len(script))
        served_h = H if REHEARSAL else json.loads(fetch(BASE + "/data/institutions.json?t=%d" % (time.time() * 1000)))
        served_u = U if REHEARSAL else json.loads(fetch(BASE + "/data/etf-universe.json?t=%d" % (time.time() * 1000)))
        check(served_h.get("generated_at") == H["generated_at"] and served_u.get("generated_at") == U["generated_at"], "the site hands out the two engines' documents of %s and %s" % (served_h.get("generated_at"), served_u.get("generated_at")))

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA, accept_downloads=True)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            if REHEARSAL:
                ctx.route("**/data/**", lambda rt: (lambda f: rt.fulfill(status=200, content_type="application/json", body=f.read_text(encoding="utf-8")) if f.exists() else rt.fulfill(status=404, body="{}"))(
                    Path(FIXTURES) / re.sub(r"\?.*$", "", rt.request.url.split("/data/", 1)[1]).join(["data/", ""]).replace("/", "__")))

            r.section("2. Institutions")
            page.goto(BASE + "/institutional-money.html?x=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector(".im-tabs", timeout=60000)
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            say("script as loaded: %s" % page.evaluate("() => [...document.scripts].map(s => s.src).filter(s => /jh-institutional-money/.test(s))"))
            say("as of: %s" % v["asof"])
            say("tiles: %s" % v["tiles"])
            tot = H["totals"]
            tiles = " | ".join(v["tiles"])
            check(v["on"] == ["Institutions · 13F"] and v["tabs"][:3] == FIRST_TABS and format(tot["managers"], ",") in tiles and near(tiles, money(tot["value_usd"])) and near(tiles, money(tot["bought_usd"]))
                  and near(tiles, money(tot["sold_usd"])) and near(tiles, money(tot["net_usd"], True)),
                  "the totals on the page are the document's: %s managers, %s held, %s bought, %s sold, %s net" % (format(tot["managers"], ","), money(tot["value_usd"]), money(tot["bought_usd"]), money(tot["sold_usd"]), money(tot["net_usd"], True)))
            want_titles = ["Sectors", "Industries", "Bought most", "Sold most", "Most new positions", "Most closed positions", "Holders rising", "Holders falling", "ETFs institutions bought", "ETFs institutions sold",
                           "Held by the most managers", "Largest positions of all managers together", "Largest buys", "Largest sales", "Largest managers", "Bought most", "Sold most", "Most shares under puts", "Most shares under calls", "New listings", "Gone"]
            have = v["titles"]
            check(all(t in have for t in want_titles) and v["pics"] >= 1 and v["hatched"] >= 8 and v["solid"] >= 8 and v["wide"] <= 1 and not v["bad"] and not errs,
                  "%d cards, every list named (%d of %d); the sector picture draws %d solid bars (bought) and %d hatched (sold); nothing overflows; no page error %s" % (v["cards"], sum(t in have for t in want_titles), len(want_titles), v["solid"], v["hatched"], errs[:2]))
            shots["1-institutions"] = page.screenshot(type="jpeg", quality=60)

            n_board = len(H["boards"]["bought"])
            g0 = page.evaluate(GRID, "i-bought")
            page.click('[data-im-toggle="i-bought"]')
            page.wait_for_timeout(300)
            g1 = page.evaluate(GRID, "i-bought")
            top = H["boards"]["bought"][0]
            check(g0 and not g0["open"] and g0["rows"] == 8 and g1["open"] and g1["rows"] == n_board and g1["first"][0][0] == top["t"] and near(g1["first"][0][2], money(top["net"], True)),
                  "\"Bought most\" showed 8 rows; a click on its title opened all %d; first %s %s (the document: %s %s)" % (g1["rows"], g1["first"][0][0], g1["first"][0][2], top["t"], money(top["net"], True)))
            hold_j = [i for i, h in enumerate(g1["head"]) if h[0].replace("▼", "").replace("▲", "").strip() == "Holders"][0]
            page.click('[data-im-sort="i-bought"][data-j="%d"]' % hold_j)
            page.wait_for_timeout(250)
            g2 = page.evaluate(GRID, "i-bought")
            page.click('[data-im-sort="i-bought"][data-j="%d"]' % hold_j)
            page.wait_for_timeout(250)
            g3 = page.evaluate(GRID, "i-bought")
            most, least = max(H["boards"]["bought"], key=lambda x: x["h"]), min(H["boards"]["bought"], key=lambda x: x["h"])
            check(g2["head"][hold_j][1] == "descending" and g2["first"][0][hold_j] == format(most["h"], ",") and g3["head"][hold_j][1] == "ascending" and g3["first"][0][hold_j] == format(least["h"], ","),
                  "a click on \"Holders\" sorts it largest first (%s: %s), a second click smallest first (%s: %s)" % (g2["first"][0][0], g2["first"][0][hold_j], g3["first"][0][0], g3["first"][0][hold_j]))
            page.fill('[data-im-q="i-bought"]', top["t"].lower())
            page.wait_for_timeout(300)
            g4 = page.evaluate(GRID, "i-bought")
            check(1 <= g4["rows"] <= 6 and any(row[0] == top["t"] for row in g4["first"]) and " of %d" % n_board in g4["count"], "typing \"%s\" in its search box leaves %d row(s): %s" % (top["t"].lower(), g4["rows"], g4["count"]))
            page.fill('[data-im-q="i-bought"]', "")
            page.wait_for_timeout(250)
            with page.expect_download(timeout=15000) as dl:
                page.click('[data-im-csv="i-bought"]')
            text = Path(dl.value.path()).read_text(encoding="utf-8")
            lines = text.strip().splitlines()                 # read_text has already made one kind of line ending of them
            check(lines[0].startswith("Ticker,Name,Net bought,Bought,Sold,Holders") and len(lines) == n_board + 1 and lines[1].split(",")[0] == least["t"],
                  "\"Download as a file\" saved %s: %d rows under the page's headings, in the order shown (first %s)" % (dl.value.suggested_filename, len(lines) - 1, lines[1].split(",")[0]))
            shots["2-board-open"] = page.screenshot(type="jpeg", quality=55)
            page.click('[data-im-toggle="i-bought"]')

            r.section("3. Every security")
            page.click('[data-im-load="i-all"]')
            page.wait_for_selector('[data-im-grid="i-all"]', timeout=45000)
            page.wait_for_timeout(500)
            ga = page.evaluate(GRID, "i-all")
            check(ga["open"] and format(len(ST["rows"]), ",") in ga["count"] and ga["rows"] == 250 and "more of" in ga["more"], "a click fetched the whole table: %s; %d rows drawn, \"%s\"" % (ga["count"], ga["rows"], ga["more"]))
            page.fill('[data-im-q="i-all"]', STOCK)
            page.wait_for_timeout(700)
            gb = page.evaluate(GRID, "i-all")
            sx = {c: i for i, c in enumerate(ST["columns"])}
            row = next(x for x in ST["rows"] if x[sx["t"]] == STOCK)
            mine = next((x for x in gb["first"] if x[0] == STOCK), None)
            check(mine is not None and mine[5] == format(row[sx["h"]], ",") and near(mine[2], money(row[sx["net"]], True)), "found %s in it: %s holders, net %s (the table in the bucket: %s, %s)" % (
                STOCK, mine and mine[5], mine and mine[2], format(row[sx["h"]], ","), money(row[sx["net"]], True)))

            r.section("4. A stock's sheet, then a manager's")
            page.fill("#im-ticker", STOCK.lower())
            page.click('#im-find button[type="submit"]')
            page.wait_for_selector('[data-im-grid="t-hold"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            sm = T["summary"]
            tiles = " | ".join(v["tiles"])
            say("sheet: %s | parts %s" % (v["sheet"], v["parts"]))
            say("tiles: %s" % v["tiles"])
            check((v["sheet"] or "").startswith(STOCK) and "?t=" + STOCK in page.url and format(sm["holders"], ",") in tiles and near(tiles, money(sm["value"])) and near(tiles, money(sm["net_usd"], True)),
                  "the ticker box opened %s: %s managers hold %s, net %s (its document: %s, %s, %s)" % (STOCK, format(sm["holders"], ","), money(sm["value"]), money(sm["net_usd"], True), sm["holders"], round(sm["value"]), round(sm["net_usd"])))
            gh, gbuy, gsell = page.evaluate(GRID, "t-hold"), page.evaluate(GRID, "t-buy"), page.evaluate(GRID, "t-sell")
            bars = page.evaluate("() => { const p = [...document.querySelectorAll('.im-pic')].find(x => /quarter by quarter/.test(x.textContent)); return p ? p.querySelectorAll('svg rect').length - 1 : 0; }")
            check(gh["first"][0][0] == T["holders"][0][1] and gbuy["first"][0][0] == T["buyers"][0][1] and gsell["first"][0][0] == T["sellers"][0][1] and bars == len(T["quarters"]),
                  "largest holder %s, largest buyer %s, largest seller %s; its quarters picture has %d columns for %d quarters on file" % (gh["first"][0][0], gbuy["first"][0][0], gsell["first"][0][0], bars, len(T["quarters"])))
            gf = page.evaluate(GRID, "t-funds")
            check(gf is not None and gf["first"][0][0] == S["funds"][0][0] and format(S["n_funds"], ",") in tiles, "funds holding it: %s funds, the largest position is %s's (its document: %s, %s)" % (
                format(S["n_funds"], ","), gf and gf["first"][0][0], S["n_funds"], S["funds"][0][0]))
            shots["3-stock-sheet"] = page.screenshot(type="jpeg", quality=58)
            page.evaluate("() => document.querySelector('[data-im-grid=\"t-hold\"]').scrollIntoView({block: 'start'})")
            page.wait_for_timeout(250)
            shots["3b-stock-holders"] = page.screenshot(type="jpeg", quality=55)
            cik = T["holders"][0][0]
            page.click('[data-im-grid="t-hold"] tbody tr:first-child .im-link')
            page.wait_for_selector('[data-im-grid="m-hold"]', timeout=45000)
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            MG = doc_of("data/institutions/m/%s.json" % cik)
            gm = page.evaluate(GRID, "m-hold")
            tiles = " | ".join(v["tiles"])
            check((v["sheet"] or "").startswith(MG["name"]) and "?m=%s" % cik in page.url and near(tiles, money(MG["value"])) and gm["first"][0][0] == MG["holdings"][0][0],
                  "a click on that holder opened the manager: %s holds %s in %s positions, the largest %s" % (MG["name"], money(MG["value"]), format(MG["n"], ","), gm["first"][0][0]))
            shots["4-manager-sheet"] = page.screenshot(type="jpeg", quality=55)
            page.click("[data-im-back]")
            page.wait_for_selector(".im-tab.on", timeout=10000)

            r.section("5. A fund's sheet")
            page.fill("#im-ticker", FUND)
            page.click('#im-find button[type="submit"]')
            page.wait_for_selector('[data-im-grid="fd-hold"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            tiles = " | ".join(v["tiles"])
            say("sheet: %s | parts %s" % (v["sheet"], v["parts"]))
            say("tiles: %s" % v["tiles"][:8])
            gd, gh = page.evaluate(GRID, "fd-days"), page.evaluate(GRID, "fd-hold")
            newest = F["series"][-1]
            check(near(tiles, money(F["aum"])) and near(tiles, money(F["w5"], True)) and gh["first"][0][0] == F["holdings"]["rows"][0][0] and v["hatched"] >= 1 and v["solid"] >= 1 and len(v["parts"]) >= 2,
                  "%s: assets %s, 5 days %s, largest holding %s; its daily-flow picture draws days in (solid) and days out (hatched); the institutions that hold the fund follow (%s managers)" % (
                      FUND, money(F["aum"]), money(F["w5"], True), gh["first"][0][0], format(TF["summary"]["holders"], ",")))
            check(gd is not None and near(gd["first"][0][1], money(newest[1], True)) and format(round(newest[2]), ",") == gd["first"][0][2], "day by day, newest first: %s (its document: %s flow %s, shares %s)" % (
                gd and gd["first"][0], newest[0], money(newest[1], True), format(round(newest[2]), ",")))
            shots["5-fund-sheet"] = page.screenshot(type="jpeg", quality=58)
            page.click("[data-im-back]")

            r.section("6. ETF flows and look-through")
            page.click('.im-tab[data-im-tab="flows"]')
            page.wait_for_selector('[data-im-grid="f-in5"]', timeout=20000)
            page.wait_for_timeout(500)
            v = page.evaluate(VIEW)
            ut = U["totals"]
            tiles = " | ".join(v["tiles"])
            say("as of: %s" % v["asof"])
            say("tiles: %s" % v["tiles"])
            check("tab=flows" in page.url and format(ut["current"], ",") in tiles and near(tiles, money(ut["w1"], True)) and near(tiles, money(ut["w5"], True)) and near(tiles, money(ut["w20"], True))
                  and format(U["sources"]["funds"].get("issuer", 0), ",") + " funds" in tiles,
                  "the flows tab: %s funds, 1 day %s, 5 days %s, 20 days %s; %s funds from their issuers' own figures" % (format(ut["current"], ","), money(ut["w1"], True), money(ut["w5"], True), money(ut["w20"], True), format(U["sources"]["funds"].get("issuer", 0), ",")))
            check(v["pics"] >= 2 and v["hatched"] >= 2 and v["solid"] >= 2 and v["wide"] <= 1 and not v["bad"], "asset classes and categories are drawn: %d pictures, money in solid (%d), money out hatched (%d)" % (v["pics"], v["solid"], v["hatched"]))
            shots["6-flows"] = page.screenshot(type="jpeg", quality=58)
            page.click('[data-im-toggle="f-in5"]')
            page.wait_for_timeout(300)
            gi = page.evaluate(GRID, "f-in5")
            b5 = U["boards"]["in5"]
            page.click('[data-im-sort="f-in5"][data-j="2"]')
            page.wait_for_timeout(250)
            gj = page.evaluate(GRID, "f-in5")
            check(gi["open"] and gi["rows"] == len(b5) and gi["first"][0][0] == b5[0]["t"] and near(gi["first"][0][2], money(b5[0]["w5"], True)) and gj["head"][2][1] == "ascending" and gj["first"][0][0] == b5[-1]["t"],
                  "\"Largest inflows, 5 days\" opened whole (%d funds, first %s %s); a click on its heading turned it round (first %s)" % (gi["rows"], gi["first"][0][0], gi["first"][0][2], gj["first"][0][0]))
            page.evaluate("() => document.querySelector('[data-im-grid=\"f-in5\"]').scrollIntoView({block: 'start'})")
            page.wait_for_timeout(250)
            shots["6b-fund-board"] = page.screenshot(type="jpeg", quality=55)
            page.click('[data-im-load="f-all"]')
            page.wait_for_selector('[data-im-grid="f-all"]', timeout=45000)
            page.wait_for_timeout(500)
            gall = page.evaluate(GRID, "f-all")
            check(format(len(FU["rows"]), ",") in gall["count"], "every fund, fetched by a click: %s" % gall["count"])
            page.click('.im-tab[data-im-tab="look"]')
            page.wait_for_selector('[data-im-grid="l-b"]', timeout=20000)
            page.wait_for_timeout(400)
            v = page.evaluate(VIEW)
            gl = page.evaluate(GRID, "l-b")
            lb = U["lookthrough"]["bought"][0]
            check(gl["first"][0][0] == lb["t"] and near(gl["first"][0][2], money(lb["lt5"], True)) and v["pics"] >= 1 and not v["bad"], "look-through: funds' inflows are buying %s most (%s over 5 days; its document: %s)" % (gl["first"][0][0], gl["first"][0][2], money(lb["lt5"], True)))
            shots["7-look-through"] = page.screenshot(type="jpeg", quality=58)
            check(not errs, "no page error through all of it: %s" % errs[:3])
            ctx.close()

            r.section("7. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            if REHEARSAL:
                ctx.route("**/data/**", lambda rt: (lambda f: rt.fulfill(status=200, content_type="application/json", body=f.read_text(encoding="utf-8")) if f.exists() else rt.fulfill(status=404, body="{}"))(
                    Path(FIXTURES) / re.sub(r"\?.*$", "", rt.request.url.split("/data/", 1)[1]).join(["data/", ""]).replace("/", "__")))
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            page.goto(BASE + "/institutional-money.html?x=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector(".im-tabs", timeout=60000)
            page.wait_for_timeout(1200)
            v = page.evaluate(VIEW)
            check(v["wide"] <= 1 and v["tabs"][:3] == FIRST_TABS and len(v["tiles"]) >= 6 and not v["bad"] and not perrs, "390 px wide: nothing runs off the screen (%d px), the first three tabs in their places, %d tiles; no page error %s" % (v["wide"], len(v["tiles"]), perrs[:2]))
            shots["8-phone"] = page.screenshot(type="jpeg", quality=50)
            page.goto(BASE + "/institutional-money.html?t=%s&x=%d" % (STOCK, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector('[data-im-grid="t-hold"]', timeout=45000)
            page.wait_for_timeout(700)
            v = page.evaluate(VIEW)
            check((v["sheet"] or "").startswith(STOCK) and v["wide"] <= 1, "an address with ?t=%s opens that sheet straight away; nothing runs off the screen (%d px)" % (STOCK, v["wide"]))
            page.goto(BASE + "/institutional-money.html?t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector(".im-tile", timeout=45000)
            check(page.evaluate("() => !document.querySelector('h2.im-sheet') && document.querySelectorAll('.im-tile').length >= 6"), "an address stamped ?t=<a time> opens the desk itself, not a sheet for a number")
            shots["8b-phone-sheet"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()

            r.section("8. chart.html: the Institutional money button")
            if REHEARSAL:
                say("a rehearsal has no chart: this part is run on the live site only")
                browser.close()
                raise SystemExit(1 if fails else 0)
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            cerrs = []
            page.on("pageerror", lambda e: cerrs.append(str(e)[:200]))
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-instm", timeout=45000, state="attached")
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function' && typeof window.jhActive === 'string'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate("() => { const all = [...document.querySelectorAll('button.wsdesk')]; const b = document.getElementById('btn-instm'); return { ids: all.map(x => x.id), glyph: b.querySelector('.g').textContent, label: b.querySelector('.l').textContent, title: b.title, active: window.jhActive }; }")
            ids = bar["ids"]
            at = ids.index("btn-instm")
            check(len(ids) >= 59 and len(ids) == len(set(ids)) and ids[at:at + 3] == ["btn-instm", "btn-13f", "btn-ldr"] and bar["label"] == "Institutional money" and bar["glyph"] == "I$" and bar["title"].startswith("Institutional money · "),
                  "the bar has %d desk buttons; \"%s %s\" stands right before 13F, and 13F and Leaders are still neighbours: %s" % (len(ids), bar["glyph"], bar["label"], ids[at - 1:at + 3]))
            page.mouse.move(800, 3)                 # the toolbar hides until the pointer reaches the top edge
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:                       # noqa: BLE001
                pass
            page.wait_for_timeout(500)
            page.evaluate("() => document.getElementById('btn-instm').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(300)
            lay = page.evaluate("""() => { const all = [...document.querySelectorAll('button.wsdesk')], W = document.documentElement.clientWidth, q = all.map(x => x.getBoundingClientRect());
              const rows = {}; q.forEach(b => { if (b.width > 0) rows[Math.round(b.top)] = (rows[Math.round(b.top)] || 0) + 1; });
              const tf = document.getElementById('tfbar').getBoundingClientRect(), me = document.getElementById('btn-instm').getBoundingClientRect();
              return { rows: Object.keys(rows).map(Number).sort((a, b) => a - b).map(k => rows[k]), bar: [tf.left, tf.top, tf.width, tf.height], box: [me.left, me.top, me.width, me.height],
                cut: all.filter((x, i) => q[i].width > 0 && (q[i].right > W + 1 || q[i].left < -1)).map(x => x.id),
                over: all.filter((x, i) => q[i].width > 0 && all.some((y, j) => j > i && q[j].width > 0 && Math.min(q[i].right, q[j].right) - Math.max(q[i].left, q[j].left) > 1 && Math.min(q[i].bottom, q[j].bottom) - Math.max(q[i].top, q[j].top) > 1)).map(x => x.id),
                top: (document.elementFromPoint(me.left + me.width / 2, me.top + me.height / 2) || {}).id || ((document.elementFromPoint(me.left + me.width / 2, me.top + me.height / 2) || {}).parentElement || {}).id }; }""")
            box = lay["box"]
            check(box[2] > 0 and box[3] > 0 and not lay["cut"] and not lay["over"], "with the bar shown, every button is inside the window and none sits on another: rows of %s, the bar %d px tall; the new button at %s, %d px wide" % (
                lay["rows"], lay["bar"][3], [round(x) for x in box[:2]], box[2]))
            shots["9-chart-bar"] = page.screenshot(type="jpeg", quality=85, clip={"x": 0, "y": 0, "width": 1600, "height": max(120, min(260, lay["bar"][1] + lay["bar"][3] + 12))})
            try:
                page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                page.click("#btn-instm", timeout=6000)
                how = "a real click at %s" % [round(x) for x in box[:2]]
            except Exception as exc:            # noqa: BLE001
                say("the pointer could not reach the button (%s; what is under that point: %s): its own click handler is called instead" % (str(exc)[:120], lay["top"]))
                page.evaluate("() => document.getElementById('btn-instm').click()")
                how = "NO real click (the button's own handler)"
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src2 = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            inner = page.frame_locator("#ws-overlay iframe")
            inner.locator(".im-tabs").wait_for(timeout=45000)
            page.wait_for_timeout(1200)
            chip = inner.locator("#im-from-chart")
            chip_text = (chip.text_content() or "") if chip.is_visible() else ""
            check(src2 == "/institutional-money.html" and chip_text.startswith(bar["active"] or "?") and how.startswith("a real click"), "%s opened %s inside the chart; the desk offers the chart's own symbol: \"%s\"" % (how, src2, chip_text))
            shots["10-desk-in-chart"] = page.screenshot(type="jpeg", quality=52)
            chip.click()
            inner.locator('h2.im-sheet').wait_for(timeout=45000)
            page.wait_for_timeout(900)
            head = inner.locator("h2.im-sheet").text_content() or ""
            check(head.startswith(bar["active"]), "a click on it opened %s's sheet inside the chart: %s" % (bar["active"], head[:90]))
            inner.locator("#im-ticker").fill(STOCK)
            inner.locator('#im-find button[type="submit"]').click()
            inner.locator('[data-im-grid="t-hold"]').wait_for(timeout=45000)
            page.wait_for_timeout(600)
            shots["11-sheet-in-chart"] = page.screenshot(type="jpeg", quality=52)
            inner.locator(".im-chartlink").click()
            page.wait_for_function("(s) => window.jhActive === s", arg=STOCK, timeout=30000)
            page.wait_for_timeout(1500)
            check(page.evaluate("() => window.jhActive") == STOCK and "chart.html" in page.url, "\"open on the chart\" on %s's sheet changed the chart itself to %s, without leaving the page" % (STOCK, STOCK))
            shots["12-chart-after"] = page.screenshot(type="jpeg", quality=45)
            say("page errors on the chart: %s" % cerrs[:3])
            ctx.close()
            browser.close()

        for k in sorted(shots):
            img = shots[k]
            b64 = base64.b64encode(img).decode("ascii")
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), shots=len(shots), period=H["period"], funds_as_of=U["as_of"])
        if fails:
            raise SystemExit(1)
        r.ok("the desk is live: institutions %s, funds as of %s; %d pictures taken" % (H["period"], U["as_of"], len(shots)))


if __name__ == "__main__":
    main()
