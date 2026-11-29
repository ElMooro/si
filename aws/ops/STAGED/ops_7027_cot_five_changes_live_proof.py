"""ops 7027 - read-only: the five COT changes on the live site, in a real browser. Re-runnable.
Nothing is written, nothing is invoked.

  1. the desk says when the next report is due by the CFTC's own calendar, and does not call a holiday week late
  2. every leader has a price; a stand-in is named on its sheet and gives no dollar figure; an index does
  3. "what followed" marks the windows that hold a roll or a dislocation, on futures prices only
  4. the first COT page (Previous view) and desk.html show ranks again while the report is the current one
  5. chart.html has a COT button right after Risk Map (named COT since ops 7029); clicking it opens the desk inside the chart
  6. on a phone: the stand-in note, no sideways scroll, no stray section badge
  7. the documents behind it: the bank, the agent's cache, the alert state
"""
from datetime import date, datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7027_cot_five_changes_live_proof"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
SHEET = """() => ({
  title: (document.querySelector('#cd-sheet h3, #cd-sheet .cd-sheet-h') || {}).innerText || null,
  stand: (document.querySelector('#cd-sheet .cd-stand') || {}).innerText || null,
  stats: [...document.querySelectorAll('#cd-sheet .cd-stat')].map(e => e.innerText.replace(/\\n+/g, ' | ')),
  dags: document.querySelectorAll('#cd-sheet .cd-dag').length,
  notes: [...document.querySelectorAll('#cd-sheet .cd-note')].map(e => e.innerText),
  panels: [...document.querySelectorAll('#cd-sheet svg text')].map(t => t.textContent).filter(t => /weekly close on the report date/.test(t)),
  paths: document.querySelectorAll('#cd-sheet svg path, #cd-sheet svg polyline').length,
  status: (document.querySelector('.cd-status') || {}).innerText || null,
  late: !!document.querySelector('.cd-status.late'),
  wide: document.documentElement.scrollWidth - document.documentElement.clientWidth,
  dots: document.querySelectorAll('.cd-dot').length,
  tiles: document.querySelectorAll('.cd-tile').length,
  badgeInStatus: !!document.querySelector('.cd-status .jh-sec-badge, .cd-status [class*=sec-badge]') || /^\\s*\\u00a7/.test((document.querySelector('.cd-status') || {}).innerText || '')
})"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def day_text(iso):
    d = datetime.strptime(iso, "%Y-%m-%d")
    return d.strftime("%a %b ") + str(d.day) + d.strftime(", %Y")


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
        r.heading("7027 - the five COT changes on the live site, in a real browser, %s" % now.isoformat(timespec="minutes"))
        doc, v2 = get("data/cot-desk.json"), get("cot/extremes/current.json")
        core = [m for m in doc["markets"] if m["core"]]
        by_t = {m["t"]: m for m in core}
        nxt = doc.get("next_report") or {}
        today = now.date()
        r.log("the document: %s %s, report %s, built %s; next report due %s (moved by %s); the first publication is %s" % (
            doc["schema"], doc["version"], doc["report_date"], doc["generated_at"][:19], nxt.get("due"), nxt.get("moved_by"), v2.get("engine_version")))
        check(doc["version"] == "3.1.0" and v2.get("engine_version") == "3.1.0" and nxt.get("due"), "both documents are the 3.1.0 engine's")
        current = bool(nxt.get("due")) and today <= date.fromisoformat(nxt["due"])
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))

            def open_sheet(t, bump):
                page.goto(BASE + "/cot-extremes.html?m=%s&t=%d" % (t, now.timestamp() + bump), wait_until="domcontentloaded", timeout=60000)
                page.wait_for_selector("#cd-t-all tbody tr", timeout=45000)
                page.wait_for_selector("#cd-sheet .cd-stat", timeout=30000)
                page.wait_for_function("() => !/Reading the market/.test((document.querySelector('#cd-sheet') || {}).innerText || '')", timeout=30000)
                page.wait_for_timeout(900)
                return page.evaluate(SHEET)

            r.section("1. When the next report is due")
            ub = open_sheet("UB", 0)
            r.log("script as served: %s" % page.evaluate("() => [...document.scripts].map(s => s.src).filter(s => /jh-cot-desk/.test(s))"))
            status = ub["status"] or ""
            r.log("status line: %s" % status[:420])
            want_due = day_text(nxt["due"])
            if current:
                check(want_due in status and "Until then this is the newest report there is" in status and not ub["late"],
                      "the report is the current one: the line names the due date (%s) and is not marked late" % want_due)
            else:
                check(want_due in status and ub["late"], "the next report is past due (%s): the line says so" % want_due)
            if nxt.get("moved_by"):
                check(" and ".join(nxt["moved_by"]) + " moves it from the Friday" in status, "it says why the date is not a Friday: %s" % nxt["moved_by"])
            check(not ub["badgeInStatus"], "no section badge sits on the status line")
            shots["1-status-and-UB"] = page.screenshot(type="jpeg", quality=55)

            r.section("2. A price for every leader")
            priced = [m for m in core if m.get("px")]
            check(len(priced) == len(core) == 62 and ub["tiles"] == 62 and ub["dots"] >= 55, "62 of 62 leaders carry a price in the document; the page draws %d tiles and %d dots on positioning against price (it drew at most 53 before)" % (ub["tiles"], ub["dots"]))
            px = by_t["UB"]["px"]
            label_stat = [s for s in ub["stats"] if s.upper().startswith(px["label"].upper())]
            check(bool(ub["stand"]) and px["stand"] in ub["stand"] and px["label"] in ub["stand"] and "no dollar figure is taken from it" in ub["stand"],
                  "the Ultra bond's sheet names its stand-in: %s" % (ub["stand"] or "")[:260])
            check(bool(label_stat) and any(px["label"] in t for t in ub["panels"]) and ub["paths"] > 4, "its price tile and price panel are drawn under the stand-in's own name: %s" % (label_stat[:1] or ub["stats"][-2:]))
            net = [s for s in ub["stats"] if ", NET" in s.upper()]
            check(bool(net) and "$" in net[0], "its dollars are face value, as for every Treasury: %s" % (net[:1]))
            emd = open_sheet("EMD", 1)
            e_net = [s for s in emd["stats"] if ", NET" in s.upper()]
            check(emd["stand"] is None and any(s.upper().startswith("S&P MIDCAP 400 INDEX") for s in emd["stats"]) and bool(e_net) and "$" in e_net[0],
                  "the S&P MidCap 400 is priced by its own index - no stand-in note - and has a dollar figure for the first time: %s" % (e_net[:1]))
            mfs = open_sheet("MFS", 2)
            m_net = [s for s in mfs["stats"] if ", NET" in s.upper()]
            check(bool(mfs["stand"]) and "EFA" in mfs["stand"] and bool(m_net) and "$" not in m_net[0], "MSCI EAFE is drawn by the fund that tracks it, said so, with no dollar figure: %s" % (m_net[:1]))

            r.section("3. What followed: windows that hold a roll")
            cl = open_sheet("CL", 3)
            foot = [n for n in cl["notes"] if "contract roll" in n]
            check(cl["dags"] >= 1 and bool(foot) and "not adjusted for the roll" in foot[0], "crude oil: %d marks, and the note under the table explains them: %s" % (cl["dags"], (foot[:1] or [""])[0][:300]))
            el = page.locator("#cd-sheet h4", has_text="What followed").first
            el.scroll_into_view_if_needed()
            page.wait_for_timeout(400)
            shots["2-CL-what-followed"] = page.screenshot(type="jpeg", quality=55)
            vx = open_sheet("VX", 4)
            check(vx["dags"] == 0 and not [n for n in vx["notes"] if "contract roll" in n], "the VIX is a cash index: no marks (a large day in it is the market itself)")
            errs = [e for e in errs if "ServiceWorker" not in e]
            check(errs == [], "no script error on any of the five sheets: %s" % errs[:3])

            r.section("4. Ranks again on the first COT page and on desk.html")
            rows = v2["contracts"]
            ok_rows = [x for x in rows if x["status"] == "ok"]
            page.goto(BASE + "/cot-extremes.html?view=classic&t=%d" % (now.timestamp() + 5), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#content table tbody tr", timeout=45000)
            page.wait_for_timeout(800)
            cls = page.evaluate("() => { const rows = [...document.querySelector('#content table tbody').rows]; return { n: rows.length, ranked: rows.filter(r => /%$/.test(r.cells[3].textContent.trim())).length, states: rows.map(r => r.cells[8].textContent.trim()).reduce((a, s) => (a[s] = (a[s] || 0) + 1, a), {}) }; }")
            r.log("the first publication: %d contracts, %d with status ok, report %s; the first page shows %s" % (len(rows), len(ok_rows), doc["report_date"], cls))
            if current:
                check(cls["n"] == len(rows) and cls["ranked"] == len(ok_rows) >= 30, "Previous view shows a rank for %d of %d contracts (it showed none on 2026-11-28, the report being over ten days old)" % (cls["ranked"], cls["n"]))
            else:
                check(cls["ranked"] == 0, "the report is past its due date: the first page withholds every rank, as the rule says")
            shots["3-previous-view"] = page.screenshot(type="jpeg", quality=50)
            page.goto(BASE + "/desk.html?t=%d" % (now.timestamp() + 6), wait_until="domcontentloaded", timeout=60000)
            try:
                page.wait_for_function("() => /Contracts processed/.test((document.getElementById('cotPanel') || {}).innerText || '')", timeout=45000)
                panel = page.evaluate("() => document.getElementById('cotPanel').innerText.replace(/\\n+/g, ' | ').slice(0, 300)")
                want = "%d/%d" % (v2["summary"]["n_processed"], v2["summary"]["n_contracts_total"])
                check(want in panel and (v2["summary"]["n_processed"] >= 30) == current, "desk.html's COT panel: %s" % panel)
            except Exception as e:               # noqa: BLE001
                check(False, "desk.html's COT panel did not fill: %s" % type(e).__name__)
            ctx.close()

            r.section("5. chart.html: the COT button")
            if os.environ.get("COT_PROOF_REHEARSAL"):
                raise SystemExit("rehearsal: sections 1-4 done, %d failed" % len(fails))
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            page.goto(BASE + "/chart.html?s=SPY&t=%d" % now.timestamp(), wait_until="domcontentloaded", timeout=60000)
            page.wait_for_selector("#btn-cot", timeout=45000)
            page.wait_for_function("() => typeof window.jhOpenWorkspace === 'function'", timeout=45000)
            page.wait_for_timeout(1500)
            bar = page.evaluate("() => { const ids = [...document.querySelectorAll('button.wsdesk')].map(b => b.id); const b = document.getElementById('btn-cot'); const q = b.getBoundingClientRect(); return { ids, title: b.title, text: b.innerText.replace(/\\n+/g, ' '), shown: q.width > 0 && q.height > 0 && getComputedStyle(b).visibility !== 'hidden' }; }")
            ids = bar["ids"]
            at = ids.index("btn-cot") if "btn-cot" in ids else -1
            check(at > 0 and ids[at - 1] == "btn-rmap" and ids[at + 1] == "btn-auc" and ids.count("btn-cot") == 1 and bar["shown"] and bar["title"].startswith("COT \u00b7 ") and bar["text"].upper() == "COT COT",
                  "the bar has one COT button, named COT, shown, between Risk Map and Treasury Auctions (%d desk buttons): \"%s\" / \"%s\"" % (len(ids), bar["title"], bar["text"]))
            check(ids.index("btn-ldr") == ids.index("btn-13f") + 1 and ids.index("btn-eva") == ids.index("btn-val") + 1, "13F and Leaders are still neighbours, EVA still follows Value: nothing moved")
            page.mouse.move(700, 3)                 # the toolbar hides until the pointer reaches the top edge
            try:
                page.wait_for_selector("#jh-ah-top.show", timeout=6000)
            except Exception:                   # noqa: BLE001
                pass
            page.wait_for_timeout(400)
            page.evaluate("() => document.getElementById('btn-cot').scrollIntoView({ inline: 'center', block: 'nearest' })")
            page.wait_for_timeout(300)
            box = page.evaluate("() => { const q = document.getElementById('btn-cot').getBoundingClientRect(); return [q.left, q.top, q.width, q.height]; }")
            shots["4-chart-bar"] = page.screenshot(type="jpeg", quality=80, clip={"x": max(0, min(box[0] - 420, 700)), "y": max(0, box[1] - 14), "width": 900, "height": box[3] + 30})
            try:
                page.mouse.move(box[0] + box[2] / 2, box[1] + box[3] / 2)
                page.click("#btn-cot", timeout=6000)
                how = "a real click at %s" % [round(x) for x in box[:2]]
            except Exception as exc:            # noqa: BLE001
                how = None
                r.log("the pointer could not click it (%s)" % str(exc)[:120])
            check(bool(how), "the pointer reaches the button on the bar and clicks it (%s)" % how)
            if not how:
                page.evaluate("() => document.getElementById('btn-cot').click()")
            page.wait_for_selector("#ws-overlay.on iframe", timeout=20000)
            src = page.evaluate("() => document.querySelector('#ws-overlay iframe').getAttribute('src')")
            n_tiles, f_status = 0, ""
            try:                                # the frame takes a moment to leave about:blank: wait inside it, do not look it up by address at once
                inner = page.frame_locator("#ws-overlay iframe")
                inner.locator(".cd-tile").first.wait_for(timeout=60000)
                page.wait_for_timeout(800)
                n_tiles = inner.locator(".cd-tile").count()
                f_status = inner.locator(".cd-status").inner_text()
            except Exception as exc:            # noqa: BLE001
                r.log("the desk inside the chart was not read: %s" % str(exc)[:160])
            check("cot-extremes.html" in (src or "") and n_tiles == 62 and want_due in f_status, "a click on it opens the desk inside the chart: %s, %d tiles, the status line as on the page" % (src, n_tiles))
            page.wait_for_timeout(600)
            shots["5-chart-desk"] = page.screenshot(type="jpeg", quality=45)
            ctx.close()

            r.section("6. On a phone")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, device_scale_factor=2, is_mobile=True, has_touch=True, user_agent=UA)
            page = ctx.new_page()
            perrs = []
            page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
            zw = open_sheet("ZW", 7)
            check(bool(zw["stand"]) and "Kansas City" in zw["stand"] and zw["wide"] <= 0 and not zw["badgeInStatus"] and perrs == [],
                  "Chicago wheat's sheet names Kansas City wheat as its stand-in; the page is %d px wider than the screen; no badge on the status line; errors %s" % (zw["wide"], perrs[:2]))
            page.evaluate("() => { const e = document.querySelector('#cd-sheet .cd-stand'); if (e) e.scrollIntoView({ block: 'center' }); }")
            page.wait_for_timeout(400)
            shots["6-phone-ZW"] = page.screenshot(type="jpeg", quality=50)
            ctx.close()
            browser.close()

        r.section("7. The documents behind it")
        manifest = get("data/warm/cftc/history/manifest.json")
        cache = get("data/cftc-all-cache.json")
        state = get("data/cot-desk/state.json")
        check(manifest.get("version") == "2.1.0" and manifest.get("phase") == "STEADY" and len(manifest["reports"]) == 6 and (manifest.get("markets_index") or {}).get("years_pending") == 0,
              "the bank: %s, %s, %d reports, newest %s, index %s" % (manifest.get("version"), manifest.get("phase"), len(manifest["reports"]), manifest.get("newest_report"), manifest.get("markets_index")))
        check(bool(cache.get("read_from")) and cache.get("contracts") == 29, "the positioning agent's cache: %s contracts, %s, cached %s" % (cache.get("contracts"), cache.get("read_from"), cache.get("cached_at")))
        age = (today - date.fromisoformat(doc["report_date"])).days
        r.log("alerts: the first publication says %s; the report is %d days old; the engine's own record of a sent report: %s; clusters in it: %d" % (
            v2.get("notification_status"), age, state.get("alerted_report"), len(v2.get("cluster_alerts") or [])))
        check(v2.get("notification_status") in ("SUPPRESSED_AUDIT_REFRESH", "NO_CLUSTER", "NOT_SENT_REPORT_NO_LONGER_NEW", "ALREADY_SENT_FOR_THIS_REPORT", "SENT"), "nothing was sent for a report that is no longer new")
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(failed_checks=len(fails), report_date=doc["report_date"], report_current=current)
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("LIVE: the due date, the prices, the roll marks, the ranks and the chart button are on the site as built")


if __name__ == "__main__":
    main()
