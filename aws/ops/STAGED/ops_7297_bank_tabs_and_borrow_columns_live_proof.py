#!/usr/bin/env python3
"""ops 7297 - read only, re-runnable: the two new chart buttons and the borrow reading on the live site, in a real browser.

Khalid, 2026-12-07 00:32 CT: "Now add them to the corresponding engines also add a tab for each on chart.html".

  1. the site serves the changed files
  2. chart.html: 62 desk buttons; Borrow cost stands right after Fails to deliver, Taiwan sales right after Global macro;
     a click on each opens its page inside the chart with its figures drawn
  3. fails-to-deliver.html: the boards carry the two borrow columns, the new board opens whole from the document, the
     glance has its tile; on a phone the page does not scroll sideways
  4. the other four engines: what each has published since its deploy (each runs on its own schedule; one that has not
     run yet is reported as waiting, not as a failure), and the short book's and the calendar's pages once they have

Screenshots are embedded as SHOT blocks. Nothing is written; no function is run; no key is read.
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
NAME = "ops_7297_bank_tabs_and_borrow_columns_live_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
BAR = """() => { const b = [...document.querySelectorAll('button.wsico.wsdesk')]; const one = id => { const e = document.getElementById(id); if (!e) return null;
  const q = e.getBoundingClientRect(); return { label: e.innerText.replace(/\\s+/g, ' ').trim(), title: e.title, shown: q.width > 0 && q.height > 0 }; };
  return { ids: b.map(x => x.id), brw: one('btn-brw'), twn: one('btn-twn') }; }"""
DESK = """() => { const t = id => { const e = document.getElementById(id); return e ? e.innerText.trim() : null; }, n = sel => document.querySelectorAll(sel).length;
  return { tiles: [...document.querySelectorAll('#ftd-glance .ftd-tile')].map(e => e.innerText.replace(/\\n+/g, ' | ')),
    tabs: [...document.querySelectorAll('#ftd-board-tabs button')].map(b => b.innerText), on: (document.querySelector('#ftd-board-tabs button.on') || {}).innerText || null,
    heads: [...document.querySelectorAll('#ftd-board-body thead th')].map(h => h.innerText.trim()), rows: n('#ftd-board-body tbody tr'),
    first: [...(document.querySelector('#ftd-board-body tbody tr') || { children: [] }).children].map(c => c.innerText.trim()),
    note: t('ftd-board-note'), count: (document.querySelector('#ftd-board-tools .ftd-count') || {}).innerText || null, open: !!document.getElementById('ftd-board-open'),
    notes: n('#ftd-notes li'), gate: document.documentElement.classList.contains('jh-landing-on'), wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""
INSIDE = {"borrow-cost": "() => ({ tiles: document.querySelectorAll('#bc-tiles .bc-tile').length, rows: document.querySelectorAll('#bc-board tbody tr').length, status: (document.getElementById('bc-status') || {}).innerText || '' })",
          "taiwan-revenue": "() => ({ tiles: document.querySelectorAll('#tw-tiles .tw-tile').length, rows: document.querySelectorAll('#tw-companies tbody tr').length, status: (document.getElementById('tw-status') || {}).innerText || '' })"}


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def fee_text(v):
    return "%s%%" % (format(int(round(v)), ",") if v >= 1000 else ("%.0f" % v) if v >= 100 else ("%.2f" % v) if v < 10 else ("%.1f" % v))


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def doc(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7297 - the Borrow cost and Taiwan sales buttons on the chart, and the borrow reading on the desks (read only)")
        desk = doc("data/fails-to-deliver.json")
        note = desk.get("borrow") or {}
        r.log("the Fails to deliver desk's document: version %s, as of %s, borrow block ok=%s (%s), boards %s" % (
            desk.get("version"), desk.get("as_of"), note.get("ok"), note.get("why"), {k: len(v) for k, v in desk["boards"].items()}))

        r.section("1. the site serves the changed files")
        want = {"/jh-chart-engine.js": ["id=btn-brw ", "id=btn-twn "], "/jh-chart-tvrail.js": ['"/borrow-cost.html"', '"/taiwan-revenue.html"'], "/chart.html": ["&bnk=20261207"],
                "/jh-fails-to-deliver.js": ["CLOSED_BOARD", "Borrow fee", "Failing and dear to borrow", "boardColumns"], "/fails-to-deliver.html": ["table.ftd-table.ftd-wide"], "/short-book.html": ["borrowLine"], "/catalyst-calendar.html": ["TAIWAN_SALES"]}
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
            check(ok, "%s is served with the change" % path)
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

            r.section("2. on the chart")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            ctx.add_init_script(held)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:180]))
            page.goto(BASE + "/chart.html?s=NVDA&t=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-brw", timeout=60000, state="attached")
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
            b, t = (ids.index("btn-brw") if "btn-brw" in ids else -1), (ids.index("btn-twn") if "btn-twn" in ids else -1)
            check(len(ids) == len(set(ids)) == 62, "the bar has %d desk buttons, none twice" % len(ids))
            check(b > 1 and ids[b - 2:b + 4] == ["btn-bofa", "btn-ftd", "btn-brw", "btn-instm", "btn-13f", "btn-ldr"], "Borrow cost stands right after Fails to deliver: %s" % ids[max(0, b - 2):b + 4])
            check(t > 0 and ids[t - 1:t + 2] == ["btn-gmac", "btn-twn", "btn-auc"], "Taiwan sales stands right after Global macro, before Auction: %s" % ids[max(0, t - 1):t + 2])
            for key, name in (("brw", "borrow cost"), ("twn", "taiwan sales")):
                one = bar.get(key) or {}
                check(one.get("shown") and name in (one.get("label") or "").lower(), "the button is shown and named: %s (hover: %s)" % (one.get("label"), str(one.get("title"))[:90]))   # the bar writes labels in capitals
            for n, (btn, part) in enumerate((("btn-brw", "borrow-cost"), ("btn-twn", "taiwan-revenue"))):
                page.mouse.move(800, 3)                              # the bar folds away when the pointer leaves it: bring it back before each click
                try:
                    page.wait_for_selector("#jh-ah-top.show", timeout=6000)
                except Exception:  # noqa: BLE001
                    pass
                page.evaluate("(id) => document.getElementById(id).scrollIntoView({ inline: 'center', block: 'nearest' })", btn)
                page.wait_for_timeout(400)
                if n == 0:
                    shots["1-chart-bar"] = page.screenshot(type="jpeg", quality=80, clip={"x": 0, "y": 0, "width": 1600, "height": 260})
                try:
                    page.click("#" + btn, timeout=6000)
                    how = "a real click"
                except Exception as exc:  # noqa: BLE001
                    how = "a scripted click (%s)" % str(exc)[:80]
                    page.evaluate("(id) => document.getElementById(id).click()", btn)
                page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
                frame = None
                for _ in range(80):
                    frame = next((f for f in page.frames if part in (f.url or "")), None)
                    if frame:
                        break
                    page.wait_for_timeout(250)
                if check(frame is not None, "%s on %s opens %s.html in the chart's workspace" % (how, btn, part)):
                    inside = {}
                    for _ in range(40):
                        try:
                            inside = frame.evaluate(INSIDE[part])
                        except Exception:  # noqa: BLE001
                            inside = {}
                        if inside.get("tiles") and inside.get("rows"):
                            break
                        page.wait_for_timeout(700)
                    check(inside.get("tiles") == 6 and (inside.get("rows") or 0) >= 20, "inside the chart the page is drawn: %s tiles, %s rows | %s" % (inside.get("tiles"), inside.get("rows"), str(inside.get("status"))[:150]))
                shots["%d-chart-%s-open" % (n + 2, part)] = page.screenshot(type="jpeg", quality=60)
                page.click("#wsx", timeout=6000)
                page.wait_for_timeout(600)
            after = look(page, BAR)
            check(len(after.get("ids") or []) == 62 and not page.evaluate("() => document.getElementById('ws-overlay').classList.contains('on')"), "the cross closes the window and the chart's 62 buttons are still there")
            check(not errs, "no script error on the chart%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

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

            r.section("3. the Fails to deliver desk with the borrow reading")
            if check(desk.get("version") == "1.4.0" and note.get("ok"), "the desk's document is of engine 1.4.0 and carries the borrow reading (table of %s)" % note.get("day")):
                boards = desk["boards"]
                dear = boards["dear_to_borrow"]
                ctx, page, errs, seen = open_page("/fails-to-deliver.html", DESK, lambda s: s.get("tiles") and s.get("rows"), 1440, 900)
                check(not seen.get("gate"), "the page is open (not the landing gate)")
                tiles = seen.get("tiles") or []
                mine = [x for x in tiles if x.lower().startswith("dear to borrow")]              # the page writes tile labels and headings in capitals (CSS)
                check(len(tiles) == 8 and len(mine) == 1 and mine[0].lower().startswith("dear to borrow | %s |" % format(note["dear"], ",")), "eight tiles; the new one: %s" % mine)
                heads = [h.lower() for h in seen.get("heads") or []]
                at_usd = heads.index("dollars") if "dollars" in heads else -9
                check(heads[at_usd + 1:at_usd + 3] == ["borrow fee", "to borrow"] and len(heads) == 14, "the two columns stand right after Dollars: %s" % (seen.get("heads") or [])[at_usd:at_usd + 3])
                fee_at = at_usd + 1
                fit = page.evaluate("() => { const b = document.getElementById('ftd-board-body'); return b.scrollWidth - b.clientWidth; }")
                check(fit <= 1, "at this width the whole table is in view: no sideways scroll inside the board (%s px)" % fit)
                first_doc = boards["largest_usd"][0]
                first = seen.get("first") or []
                want_fee = fee_text(first_doc["bf"]) if first_doc.get("bf") is not None else "–"
                check(first[:1] == [first_doc["s"]] and first[fee_at:fee_at + 1] == [want_fee], "largest in dollars, first row %s: fee on the page %s, in the document %s; to borrow %s" % (first[:1], first[fee_at:fee_at + 1], want_fee, first[fee_at + 1:fee_at + 2]))
                check(len(seen.get("tabs") or []) == 11 and "Failing and dear to borrow" in (seen.get("tabs") or []), "eleven boards, the new one among them")
                top(page, "#s-boards")
                shots["4-desk-boards-with-borrow"] = page.screenshot(type="jpeg", quality=72)
                at = (seen.get("tabs") or []).index("Failing and dear to borrow") + 1
                page.click("#ftd-board-tabs button:nth-child(%d)" % at)
                page.wait_for_timeout(500)
                now = look(page, DESK)
                check(now.get("on") == "Failing and dear to borrow" and now.get("rows") == min(15, len(dear)) and (now.get("first") or [None])[0] == dear[0]["s"],
                      "the new board shows %s rows of %s; first %s at %s" % (now.get("rows"), len(dear), (now.get("first") or [None])[0], (now.get("first") or [None] * 9)[fee_at]))
                check("Read " in (now.get("note") or "") and "not a quote" in (now.get("note") or ""), "the note under it: %s" % str(now.get("note"))[-260:])
                page.click("#ftd-board-open")
                page.wait_for_timeout(700)
                opened = look(page, DESK)
                check(opened.get("rows") == len(dear) and not opened.get("open") and (opened.get("count") or "").startswith("The whole list: %s rows" % format(len(dear), ",")),
                      "Open the whole list: %s rows on the page, %s in the document | %s" % (opened.get("rows"), len(dear), opened.get("count")))
                top(page, "#s-boards")
                shots["5-desk-dear-to-borrow"] = page.screenshot(type="jpeg", quality=72)
                page.click("#ftd-board-tabs button:nth-child(1)")
                page.wait_for_timeout(400)
                page.click("#ftd-board-open")
                whole = {}
                for _ in range(40):
                    page.wait_for_timeout(700)
                    whole = look(page, DESK)
                    if (whole.get("rows") or 0) > 60:
                        break
                wf = whole.get("first") or []
                check((whole.get("rows") or 0) > 60 and wf[:1] == [first_doc["s"]] and wf[fee_at:fee_at + 1] == [want_fee],
                      "a board opened whole from the table (%s rows) keeps the reading of the rows the document gave one: %s %s" % (whole.get("rows"), wf[:1], wf[fee_at:fee_at + 1]))
                top(page, "#s-glance")
                shots["6-desk-glance"] = page.screenshot(type="jpeg", quality=72)
                check(not errs, "no script error on the desk%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
                ctx, page, errs, seen = open_page("/fails-to-deliver.html", DESK, lambda s: s.get("tiles") and s.get("rows"), 390, 844, mobile=True)
                check(len(seen.get("tiles") or []) == 8 and seen.get("wide", 9) <= 1 and not errs, "on a phone: eight tiles, no sideways scroll of the page (%s px), no script error" % seen.get("wide"))
                top(page, "#s-boards")
                shots["7-desk-phone-boards"] = page.screenshot(type="jpeg", quality=68)
                ctx.close()

            r.section("4. the other four engines, each on its own run")
            sb = doc("data/short-book.json")
            if sb.get("version") == "1.2.0":
                bc = sb.get("borrow_context") or {}
                with_it = [x for x in sb.get("book") or [] if x.get("borrow")]
                check(bc.get("ok") is not None, "short book 1.2.0 published %s: %s rows, %s with a borrow reading; dear %s; scarce %s (%s)" % (
                    str(sb.get("generated_at"))[:16], len(sb.get("book") or []), len(with_it), bc.get("dear"), bc.get("scarce"), bc.get("why")))
                ctx, page, errs, seen = open_page("/short-book.html", "() => ({ rows: document.querySelectorAll('#book .srow').length, lines: [...document.querySelectorAll('#book .borrow-line')].map(e => e.innerText) })",
                                                  lambda s: s.get("rows") or len(sb.get("book") or []) == 0, 1440, 900)
                check(len(seen.get("lines") or []) == len(with_it) and not errs, "the short book page shows the cost beside %s rows: %s" % (len(seen.get("lines") or []), (seen.get("lines") or [])[:3]))
                shots["8-short-book"] = page.screenshot(type="jpeg", quality=70)
                ctx.close()
            else:
                waiting.append("short book (its own run is at 21:56 UTC; published version %s)" % sb.get("version"))
            st = doc("data/ai-infra-stack.json")
            if st.get("version") == "1.1.0":
                tc = st.get("taiwan_chain") or {}
                layers = [(x["layer"], x["taiwan_sales"]["yoy"]) for x in st.get("stack") or [] if x.get("taiwan_sales")]
                check(tc.get("ok") and len(layers) >= 5, "AI infrastructure stack 1.1.0 published %s: Taiwan month %s on %s layers %s | %s" % (str(st.get("generated_at"))[:16], tc.get("month"), len(layers), layers, tc.get("headline")))
            else:
                waiting.append("AI infrastructure stack (published version %s)" % st.get("version"))
            af = doc("data/apac-flows.json")
            if af.get("version") == "1.2.0":
                cs = af.get("taiwan_company_sales") or {}
                br = [(x["name"][:28], [(c["name"], c["yoy"]) for c in x.get("tw_monthly_sales") or []]) for x in af.get("bridges") or [] if x.get("tw_monthly_sales")]
                check(cs.get("ok") and br, "APAC flows 1.2.0 published %s: company sales of %s; bridges %s" % (str(af.get("generated_at"))[:16], cs.get("month"), br))
            else:
                waiting.append("APAC flows (published version %s)" % af.get("version"))
            cal = doc("data/catalyst-calendar.json")
            if cal.get("version") == "2.1.0":
                tw = [e for e in cal.get("events") or [] if e.get("type") == "TAIWAN_SALES"]
                check(1 <= len(tw) <= 4, "catalyst calendar 2.1.0 published %s: %s" % (str(cal.get("as_of"))[:16], [(e["date"], e["title"]) for e in tw]))
                ahead = [e for e in tw if e.get("days_to", -1) >= 0]
                ctx, page, errs, seen = open_page("/catalyst-calendar.html", "() => ({ text: document.body.innerText })", lambda s: "Taiwan" in (s.get("text") or "") or not ahead, 1440, 900)
                check((not ahead or ahead[0]["title"] in (seen.get("text") or "")) and not errs, "the calendar page lists it: %s" % (ahead[0]["title"] if ahead else "no date ahead in the window"))
                ctx.close()
            else:
                waiting.append("catalyst calendar (its own run is at 12:00 UTC; published version %s)" % cal.get("version"))
            for w in waiting:
                r.warn("waiting for its own run: %s" % w)
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), waiting=len(waiting), screenshots=len(shots))
        if not fails:
            r.ok("the two buttons and the borrow reading work on the live site%s" % ("; %d engine(s) have yet to make their own run" % len(waiting) if waiting else "; all four other engines have published"))
        else:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
