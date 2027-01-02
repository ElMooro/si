"""ops 7022 - live proof of the COT desk in a real browser.  Read-only: nothing is written, nothing is invoked.
Re-runnable.

Khalid, 2026-11-28: "improve this engine: https://justhodl.ai/cot-extremes.html add whatever data and readings that
would improve it exponentially and also add a lot of visuals".  Go-live: ops 7021.

The live page is opened as a reader opens it and held against the engine's own document, read here from the
warehouse:
  * the page shows the report the document carries, and its own check of the document finds nothing;
  * the map has one tile per leader; a real pointer click on a tile opens that market's sheet with its figures, its
    charts drawn from the market's own document, every group, what followed and every week;
  * Who / Ranked against / Markets / Class / Colour each redraw the page to what the document gives for that choice;
  * the table sorts both ways with blanks last, opens whole, finds a market, and saves a file;
  * Previous view shows the first COT page, and Back to the desk returns without a reload;
  * on a phone the page and an open sheet fit the screen;
  * from chart.html, the workspace entry for COT extremes opens the page.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import os
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7022_cot_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
MINUS = "−"


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fmt_int(v, sign=False):
    s = "{:,}".format(abs(int(round(v))))
    return (MINUS if v < 0 else "+" if sign and v > 0 else "") + s


def group_key(doc, role, m):
    r = next(x for x in doc["roles"] if x["key"] == role)
    return r.get("legacy") or (r.get(m["detail"]) if m.get("detail") else None)


def rank(doc, role, m, win):
    k = group_key(doc, role, m)
    g = (m.get("g") or {}).get(k) if k else None
    return (g.get("p") or {}).get(win) if g else None


def extremes(doc, rows, role, win):
    ranked = [(rank(doc, role, m, win), m) for m in rows]
    ranked = [(p, m) for p, m in ranked if p is not None]
    return (sorted((m["t"] or m["name"]) for p, m in ranked if p >= doc["thresholds"]["high"]),
            sorted((m["t"] or m["name"]) for p, m in ranked if p <= doc["thresholds"]["low"]), len(ranked))


STATE = r"""() => { const q = (s) => document.querySelector(s), qa = (s) => [...document.querySelectorAll(s)], t = (e) => e ? (e.innerText || e.textContent || '').replace(/\s+/g, ' ').trim() : null;
  const kpi = qa('.cd-kpi').map(k => ({ l: t(k.querySelector('.cd-kpi-l')), v: t(k.querySelector('.cd-kpi-v')), names: [...k.querySelectorAll('.cd-kpi-s .cd-link')].map(t) }));
  return { status: t(q('.cd-status')), check: t(q('#cd-check')), kpi, tiles: qa('.cd-tile').length, tileIds: qa('.cd-tile').map(e => e.getAttribute('data-id')),
    on: Object.fromEntries(['role', 'win', 'scope', 'cls', 'color', 'size'].map(a => [a, (qa('.cd-chip.on[data-act="' + a + '"]')[0] || {}).getAttribute ? qa('.cd-chip.on[data-act="' + a + '"]')[0].getAttribute('data-val') : null])),
    secs: qa('#cot-desk .cd-sec').map(s => s.id), bars: qa('#cd-moves .cd-bar').length, dots: qa('#cd-scatter .cd-dot').length, rows: qa('#cd-t-all tbody tr').length,
    high: qa('#cd-extremes .cd-card')[0] ? [...qa('#cd-extremes .cd-card')[0].querySelectorAll('.cd-xrow strong')].map(t) : [], low: qa('#cd-extremes .cd-card')[1] ? [...qa('#cd-extremes .cd-card')[1].querySelectorAll('.cd-xrow strong')].map(t) : [],
    highHead: t(qa('#cd-extremes .cd-card h4')[0]), dollar: t(q('#cd-dollar .cd-big')), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
    badges: qa('.jh-secbadge.float').map(b => ({ n: t(b), inDesk: !!b.closest('#cot-desk'), where: (b.closest('[id]') || {}).id || '', next: b.nextElementSibling ? (b.nextElementSibling.id || b.nextElementSibling.className || b.nextElementSibling.tagName) : '' })),
    deskHidden: q('#cot-desk').hidden, classicHidden: q('#classic-view').hidden }; }"""
SHEET = r"""() => { const q = (s) => document.querySelector(s), qa = (s) => [...document.querySelectorAll(s)], t = (e) => e ? (e.innerText || e.textContent || '').replace(/\s+/g, ' ').trim() : null;
  const box = q('#cd-sheet .cd-sheetbox'); if (!box) return null;
  return { head: t(box.querySelector('h3')), stats: qa('#cd-sheet .cd-stat').map(s => ({ l: t(s.querySelector('.cd-kpi-l')), v: t(s.querySelector('.cd-stat-v')), n: t(s.querySelector('.cd-kpi-n')) })),
    paths: qa('#cd-sheet-chart svg path').length, titles: qa('#cd-sheet-chart svg text').map(t).filter(x => /contracts|rank against|weekly close|traders|open interest/i.test(x)),
    groups: qa('#cd-t-groups tbody tr').map(r => t(r.cells[0]) + '|' + t(r.cells[4])), eps: qa('#cd-t-eps tbody tr').length, weeks: qa('#cd-t-weeks tbody tr').length,
    firstWeek: t((qa('#cd-t-weeks tbody tr')[0] || {}).cells ? qa('#cd-t-weeks tbody tr')[0].cells[0] : null), read: t(q('#cd-sheet-read')), study: qa('#cd-sheet table.cd-t').length,
    on: Object.fromEntries(['set', 'span'].map(a => [a, (qa('#cd-sheet .cd-chip.on[data-act="' + a + '"]')[0] || { getAttribute: () => null }).getAttribute('data-val')])),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
TABLE = r"""(col) => { const hs = [...document.querySelectorAll('#cd-t-all thead th')], i = hs.findIndex(h => h.querySelector('button').getAttribute('data-col') === col);
  return { sort: hs[i].getAttribute('aria-sort'), cells: [...document.querySelectorAll('#cd-t-all tbody tr')].map(r => (r.cells[i].innerText || '').trim()), names: [...document.querySelectorAll('#cd-t-all tbody tr')].map(r => (r.cells[0].querySelector('strong') || {}).innerText) }; }"""


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(text)
            if not ok:
                fails.append(text)
            return ok
        r.heading("7022 - the COT desk on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        doc = json.loads(s3.get_object(Bucket=LIVE, Key="data/cot-desk.json")["Body"].read())
        v2 = json.loads(s3.get_object(Bucket=LIVE, Key="cot/extremes/current.json")["Body"].read())
        core = [m for m in doc["markets"] if m["core"]]
        by_t = {m["t"]: m for m in core}
        r.log("the document: %s %s, report %s, built %s; %d markets, %d leaders" % (doc["schema"], doc["version"], doc["report_date"], doc["generated_at"][:19], len(doc["markets"]), len(core)))
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA, accept_downloads=True)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto(BASE + "/cot-extremes.html?t=%d" % now.timestamp(), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#cd-t-all tbody tr", timeout=45000)
            page.wait_for_timeout(1500)
            st = page.evaluate(STATE)

            r.section("1. The page is the document")
            src = page.evaluate("() => [...document.scripts].map(s => s.src).filter(s => /jh-cot-desk/.test(s))")
            r.log("script as served: %s" % src)
            check(doc["report_date"] in page.evaluate("() => window.JHCotDeskPage.then(a => a.doc().report_date)") and st["deskHidden"] is False and st["classicHidden"] is True,
                  "the desk is what opens, on the report the document carries (%s)" % doc["report_date"])
            d = datetime.strptime(doc["report_date"], "%Y-%m-%d")
            want_date = d.strftime("%a %b ") + str(d.day) + d.strftime(", %Y")
            check(want_date in (st["status"] or ""), "the status line names the report date: %s" % (st["status"] or "")[:230])
            check("None differ" in (st["check"] or ""), "the page's own check: %s" % st["check"])
            check(st["secs"] == ["cd-glance", "cd-map", "cd-extremes", "cd-moves", "cd-breadth", "cd-scatter", "cd-dollar", "cd-usd", "cd-table", "cd-method"],
                  "ten sections, each under its own heading: %s" % st["secs"])
            loose = [x for x in st["badges"] if x["inDesk"]]
            check(not loose, "no loose section badge in the desk (%d)" % len(loose))
            if [x for x in st["badges"] if not x["inDesk"]]:
                r.log("loose badges outside the desk, on blocks this work did not touch: %s" % json.dumps([x for x in st["badges"] if not x["inDesk"]]))
            high, low, n_ranked = extremes(doc, core, "spec", "3y")
            check(st["tiles"] == len(core) and sorted(st["tileIds"]) == sorted(m["id"] for m in core), "the map has one tile for each of the %d leaders" % len(core))
            check(sorted(st["high"]) == high and sorted(st["low"]) == low and sorted(doc["summary"]["high"]) == high and sorted(doc["summary"]["low"]) == low,
                  "the extremes shown are the document's: high %s, low %s" % (st["high"], st["low"]))
            check(st["kpi"][0]["v"] == str(len(high)) and st["kpi"][1]["v"] == str(len(low)), "the headline counts are theirs: %s high, %s low of %d ranked" % (st["kpi"][0]["v"], st["kpi"][1]["v"], n_ranked))
            bet = (doc.get("dollar") or {}).get("spec_now")
            if bet:
                want = "$%.1fbn %s" % (abs(bet["usd"]) / 1e9, "long the dollar" if bet["usd"] >= 0 else "short the dollar")
                check(st["dollar"] == want, "the bet on the dollar reads the document's figure: %s" % st["dollar"])
            priced = [m for m in core if m.get("px") and rank(doc, "spec", m, "3y") is not None and m["px"].get("chg13w") is not None]
            check(st["dots"] == len(priced), "positioning against price draws every ranked leader with a banked price (%d)" % st["dots"])
            shots["1-top"] = page.screenshot(type="jpeg", quality=55)

            r.section("2. A real click on a tile opens the market's sheet")
            mk = by_t["NG"]
            page.locator(".cd-tile[data-id='%s']" % mk["id"]).scroll_into_view_if_needed()
            page.wait_for_timeout(300)
            box = page.locator(".cd-tile[data-id='%s']" % mk["id"]).bounding_box()
            page.mouse.move(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
            page.wait_for_timeout(200)
            tip = page.evaluate("() => { const t = document.querySelector('.cd-tip'); return t && t.style.display !== 'none' ? t.textContent : null; }")
            check(bool(tip) and "Natural Gas" in tip and "Large speculators" in tip, "the pointer over the tile reads it out: %s" % (tip or "").replace("\n", " / ")[:200])
            page.mouse.click(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
            page.wait_for_selector("#cd-sheet-chart svg path", timeout=30000)
            page.wait_for_selector("#cd-t-weeks tbody tr", timeout=15000)
            page.wait_for_timeout(600)
            sh = page.evaluate(SHEET)
            nc = mk["g"]["nc"]
            check("NG" in sh["head"] and "Natural Gas" in sh["head"], "the sheet is the market clicked: %s" % sh["head"][:120])
            check(sh["stats"][0]["v"] == fmt_int(nc["net"], True) and sh["stats"][2]["v"] == fmt_int(nc["d1"], True), "its net position and week's change are the document's: %s, %s" % (sh["stats"][0]["v"], sh["stats"][2]["v"]))
            check(sh["paths"] >= 9 and len(sh["titles"]) >= 5, "the charts are drawn from the market's own document: %d lines in panels %s" % (sh["paths"], sh["titles"]))
            check(len(sh["groups"]) == len(mk["g"]) and any(x.endswith("|" + fmt_int(nc["net"], True)) for x in sh["groups"]), "every group this week is listed (%d): %s" % (len(sh["groups"]), sh["groups"]))
            check(sh["eps"] >= 1 and sh["weeks"] == 12 and doc["report_date"][:4] in (sh["firstWeek"] or ""), "what followed and every week are there (first week shown %s)" % sh["firstWeek"])
            page.evaluate("() => document.getElementById('cd-sheet-chart').scrollIntoView({block: 'start'})")
            page.wait_for_timeout(400)
            hit = page.locator("#cd-sheet-chart svg .cd-hit").bounding_box()
            page.mouse.move(hit["x"] + hit["width"] * 0.5, max(20, hit["y"]) + 120)
            page.wait_for_timeout(200)
            read = page.evaluate("() => document.getElementById('cd-sheet-read').textContent")
            check(bool(re.search(r"(Mon|Tue|Wed) \w{3} \d{1,2}, \d{4}", read)) and "Large speculators" in read, "the pointer over the charts reads out a week: %s" % read[:200])
            page.click("#cd-sheet .cd-chip[data-act='span'][data-val='all']")
            page.wait_for_timeout(500)
            page.click("#cd-sheet .cd-chip[data-act='set'][data-val='detail']")
            page.wait_for_timeout(500)
            sh2 = page.evaluate(SHEET)
            check(sh2["on"] == {"set": "detail", "span": "all"} and any("Managed money" in x or "rank against" in x for x in sh2["titles"]), "the sheet turns to the disaggregated groups over the whole record: %s" % sh2["titles"][:4])
            page.click("#cd-t-weeks + .cd-more, #cd-sheet .cd-more[data-tbl='cd-t-weeks']")
            page.wait_for_timeout(500)
            weeks_all = page.evaluate("() => document.querySelectorAll('#cd-t-weeks tbody tr').length")
            check(weeks_all > 900, "every week opens whole (%d reports)" % weeks_all)
            page.evaluate("() => document.getElementById('cd-sheet').scrollIntoView()")
            page.wait_for_timeout(300)
            shots["2-sheet"] = page.screenshot(type="jpeg", quality=55)
            page.click("#cd-sheet [data-act='close']")
            page.wait_for_timeout(300)
            check(page.evaluate("() => document.getElementById('cd-sheet').hidden") is True, "the sheet closes")

            r.section("3. The reader's choices redraw the page to what the document gives")
            for act, val, role, win, rows in (("role", "fast", "fast", "3y", core), ("win", "1y", "fast", "1y", core), ("role", "comm", "comm", "1y", core)):
                page.click("#cd-glance .cd-chip[data-act='%s'][data-val='%s']" % (act, val))
                page.wait_for_timeout(500)
                s2 = page.evaluate(STATE)
                high, low, n_ranked = extremes(doc, rows, role, win)
                shown_high = sorted(s2["high"]) if high else []
                shown_low = sorted(s2["low"]) if low else []
                check(s2["on"][act] == val and s2["kpi"][0]["v"] == str(len(high)) and s2["kpi"][1]["v"] == str(len(low)) and (not high or shown_high == high) and (not low or shown_low == low),
                      "%s over %s: %d high %s, %d low %s (of %d ranked)" % (role, win, len(high), high[:6], len(low), low[:6], n_ranked))
            page.click("#cd-glance .cd-chip[data-act='role'][data-val='spec']")
            page.click("#cd-glance .cd-chip[data-act='win'][data-val='3y']")
            page.click("#cd-glance .cd-chip[data-act='scope'][data-val='all']")
            page.wait_for_timeout(900)
            s3_ = page.evaluate(STATE)
            high, low, n_ranked = extremes(doc, doc["markets"], "spec", "3y")
            check(s3_["tiles"] == len(doc["markets"]) and s3_["kpi"][0]["v"] == str(len(high)) and s3_["kpi"][1]["v"] == str(len(low)), "all markets: %d tiles, %d high and %d low of %d ranked" % (s3_["tiles"], len(high), len(low), n_ranked))
            over = page.evaluate("() => [...document.querySelectorAll('.cd-tile .cd-tn')].filter(e => e.scrollWidth > e.parentElement.clientWidth + 1).length")
            check(not [x for x in s3_["badges"] if x["inDesk"]] and over == 0, "with every market drawn the desk still has no loose section badge (%d) and names fit their tiles (%d of %d do not)" % (
                len([x for x in s3_["badges"] if x["inDesk"]]), over, s3_["tiles"]))
            shots["3-all"] = page.screenshot(type="jpeg", quality=50)
            page.click("#cd-glance .cd-chip[data-act='cls'][data-val='power']")
            page.wait_for_timeout(600)
            s4 = page.evaluate(STATE)
            n_power = sum(1 for m in doc["markets"] if m["cls"] == "power")
            check(s4["tiles"] == n_power, "one class alone: %d power markets" % s4["tiles"])
            page.click("#cd-glance .cd-chip[data-act='cls'][data-val='']")
            page.click("#cd-glance .cd-chip[data-act='scope'][data-val='leaders']")
            page.click("#cd-map .cd-chip[data-act='color'][data-val='d1']")
            page.wait_for_timeout(600)
            moved = max(core, key=lambda m: (m["g"]["nc"].get("d1_pct") if m["g"]["nc"].get("d1_pct") is not None else 0))
            sold = min(core, key=lambda m: (m["g"]["nc"].get("d1_pct") if m["g"]["nc"].get("d1_pct") is not None else 0))
            texts = page.evaluate("(ids) => ids.map(i => (document.querySelector('.cd-tile[data-id=\"' + i + '\"] .cd-tv') || {}).textContent || '')", [moved["id"], sold["id"]])
            check(texts[0].startswith("+") and texts[1].startswith(MINUS), "coloured by the week's move: %s %s, %s %s" % (moved["t"], texts[0], sold["t"], texts[1]))
            page.click("#cd-map .cd-chip[data-act='color'][data-val='rank']")
            page.wait_for_timeout(400)

            r.section("4. Every market: sorts both ways, opens whole, finds, saves")
            page.click("#cd-t-all th button[data-col='net']")
            page.wait_for_timeout(400)
            t1 = page.evaluate(TABLE, "net")
            nets = sorted((m["g"]["nc"]["net"] for m in core), reverse=True)
            check(t1["sort"] == "descending" and t1["cells"][0] == fmt_int(nets[0], True) and t1["cells"][1] == fmt_int(nets[1], True), "one click sorts by net position, largest first: %s" % t1["cells"][:3])
            page.click("#cd-t-all th button[data-col='net']")
            page.wait_for_timeout(400)
            t2 = page.evaluate(TABLE, "net")
            check(t2["sort"] == "ascending" and t2["cells"][0] == fmt_int(nets[-1], True), "a second click turns it round: %s" % t2["cells"][:3])
            page.click("#cd-t-all th button[data-col='p10']")
            page.wait_for_timeout(300)
            page.click("#cd-table .cd-more[data-tbl='cd-t-all']")
            page.wait_for_timeout(400)
            t3 = page.evaluate(TABLE, "p10")
            blanks = [i for i, c in enumerate(t3["cells"]) if c == "—"]
            n_blank = sum(1 for m in core if rank(doc, "spec", m, "10y") is None)
            check(len(t3["cells"]) == len(core) and len(blanks) == n_blank and (not blanks or blanks == list(range(len(core) - n_blank, len(core)))),
                  "the list opens whole (%d rows) and the %d markets without a ten-year rank sit last" % (len(t3["cells"]), n_blank))
            page.click("#cd-t-all th button[data-col='p10']")
            page.wait_for_timeout(300)
            t4 = page.evaluate(TABLE, "p10")
            blanks = [i for i, c in enumerate(t4["cells"]) if c == "—"]
            check(not blanks or blanks == list(range(len(core) - n_blank, len(core))), "and still last when turned round")
            page.fill("#cd-q", "gold")
            page.wait_for_timeout(500)
            found = page.evaluate(TABLE, "net")["names"]
            check(found == ["GC"], "the search box finds a market: %s" % found)
            page.fill("#cd-q", "")
            page.wait_for_timeout(300)
            with page.expect_download(timeout=20000) as dl:
                page.click("#cd-table [data-act='csv']")
            saved = Path(dl.value.path()).read_text(encoding="utf-8").splitlines()
            check(dl.value.suggested_filename == "cot-%s-spec.csv" % doc["report_date"] and len(saved) == len(core) + 1 and saved[0].startswith("Market,Order,Class,Open interest"),
                  "the file saved holds every row in view and a header (%s, %d lines)" % (dl.value.suggested_filename, len(saved)))
            page.click("#cd-moves .cd-more")
            page.wait_for_timeout(400)
            n_bars = page.evaluate("() => document.querySelectorAll('#cd-moves .cd-bar').length")
            check(n_bars == sum(1 for m in core if m["g"]["nc"].get("d1_pct") is not None), "who moved opens whole (%d bars)" % n_bars)

            r.section("5. The first COT page is one click away")
            page.click("#cot-view-btn")
            page.wait_for_selector("#content table tbody tr", timeout=30000)
            page.wait_for_timeout(500)
            cl = page.evaluate("() => ({ rows: document.querySelector('#content table tbody').rows.length, deskHidden: document.getElementById('cot-desk').hidden, url: location.search, btn: document.getElementById('cot-view-btn').textContent, note: document.getElementById('cot-fallback').hidden })")
            check(cl["rows"] == len(v2["contracts"]) and cl["deskHidden"] and "view=classic" in cl["url"] and cl["btn"] == "Back to the desk" and cl["note"] is True,
                  "Previous view shows the first page: %d contracts of the v2 publication, the address says ?view=classic" % cl["rows"])
            shots["4-classic"] = page.screenshot(type="jpeg", quality=50)
            page.click("#cot-view-btn")
            page.wait_for_timeout(500)
            back = page.evaluate(STATE)
            check(back["deskHidden"] is False and back["tiles"] == len(core) and "view=classic" not in page.evaluate("() => location.search"), "Back to the desk returns to it as it was, without a reload")
            check(errs == [], "no script error on the page: %s" % errs)
            ctx.close()

            r.section("6. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            page.goto(BASE + "/cot-extremes.html?t=%d" % (now.timestamp() + 1), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#cd-t-all tbody tr", timeout=45000)
            page.wait_for_timeout(1500)
            ph = page.evaluate(STATE)
            check(ph["wide"] == 0 and ph["tiles"] == len(core), "the page fits the screen (sideways overflow %d px) with every tile (%d)" % (ph["wide"], ph["tiles"]))
            shots["5-phone"] = page.screenshot(type="jpeg", quality=50)
            page.locator(".cd-tile[data-id='%s']" % by_t["ES"]["id"]).tap()
            page.wait_for_selector("#cd-sheet-chart svg path", timeout=30000)
            page.wait_for_timeout(700)
            psh = page.evaluate(SHEET)
            check(psh["wide"] == 0 and "S&P 500" in psh["head"] and psh["paths"] >= 9, "a tap opens the sheet and it fits too (overflow %d px, %d lines drawn)" % (psh["wide"], psh["paths"]))
            page.evaluate("() => document.getElementById('cd-sheet').scrollIntoView()")
            page.wait_for_timeout(300)
            shots["6-phone-sheet"] = page.screenshot(type="jpeg", quality=50)
            check(perrs == [], "no script error on the phone: %s" % perrs)
            ctx.close()

            r.section("7. From chart.html")
            if os.environ.get("COT_PROOF_REHEARSAL"):
                raise SystemExit("rehearsal: sections 1-6 done, %d failed" % len(fails))
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            page.goto(BASE + "/chart.html?s=SPY", wait_until="domcontentloaded", timeout=60000)
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            page.evaluate("() => window.jhOpenWorkspace('cot')")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            frame = next((f for f in page.frames if "cot-extremes" in (f.url or "")), None)
            ok = False
            if frame:
                try:
                    frame.wait_for_selector(".cd-tile", timeout=45000)
                    ok = frame.evaluate("() => document.querySelectorAll('.cd-tile').length") == len(core)
                except Exception:               # noqa: BLE001
                    ok = False
            check("cot-extremes.html" in (src or "") and ok, "the chart's workspace entry for COT extremes (jhOpenWorkspace('cot'), called here, not clicked) opens the desk inside the chart: %s" % src)
            buttons = page.evaluate("() => [...document.querySelectorAll('[id^=btn-]')].filter(b => /cot/i.test(b.id + ' ' + (b.title || '') + ' ' + b.textContent)).map(b => b.id)")
            r.log("buttons on the chart's bar that name COT: %s (none means the desk is reached through the workspace list, not a bar button)" % buttons)
            shots["7-chart"] = page.screenshot(type="jpeg", quality=45)
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), report_date=doc["report_date"])
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the COT desk shows the engine's document, every choice redraws to it, a click opens a market whole, the first page is one click away")


if __name__ == "__main__":
    main()
