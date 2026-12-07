#!/usr/bin/env python3
"""ops 7305 - read only, re-runnable: the four research engines and the Taiwan export-orders feed after their own runs,
and the microcap page's two borrow columns in a real browser.

Khalid, 2026-12-07 02:14 CT: "First work on this: Not done - Four engines left alone ... - Broken feed found".

  1. the site serves the changed page files
  2. what each engine has published since its deploy (each runs on its own schedule; one that has not run yet is reported
     as waiting, not as a failure): microcap float squeeze 1.2.0 (evening tick, about 22:00 UTC), squeeze pre-trigger
     2.1.0 (23:32 UTC), Asia leads 1.5.0 (14:01 UTC), boom stage 1.8.0 (14:07 UTC), Taiwan export orders 1.1.0
     (06:03 UTC), APAC flows 1.2.1
  3. microcap-float-squeeze.html in a browser: the Company request coverage table carries the two borrow columns, their
     figures are the document's, sorting by the fee puts the dearest first, a phone shows the page whole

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
NAME = "ops_7305_research_engines_own_runs_and_microcap_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
BOARD = """() => { const b = document.getElementById('board'), t = id => (document.getElementById(id) || {}).innerText || '';
  const rows = [...b.querySelectorAll('tbody tr')].map(tr => [...tr.children].slice(0, 10).map(td => td.innerText.trim().slice(0, 60)));
  return { heads: [...b.querySelectorAll('thead th')].map(h => h.innerText.trim()), keys: [...b.querySelectorAll('thead th[data-k]')].map(h => h.dataset.k),
    n: rows.length, rows: rows.slice(0, 6), status: t('status').slice(0, 260), count: t('rows'), mode: (document.getElementById('mode') || {}).value,
    foot: /Borrow context:/.test(document.body.innerText), gate: document.documentElement.classList.contains('jh-landing-on'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=40) as resp:
        return resp.read().decode("utf-8", "replace")


def page_fee(v):
    return format(v, ",.2f")


def near(cell, v):
    """The page's figure is the document's, to the cent it is written to."""
    try:
        return abs(float(str(cell).replace(",", "")) - float(v)) <= 0.0051
    except (TypeError, ValueError):
        return False


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        def wait(text):
            waiting.append(text)
            r.warn(clean("waiting: " + text)[:600])

        def doc(key):
            return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

        r.heading("ops 7305 - the four research engines after their own runs, and the microcap page's borrow columns (read only)")

        r.section("1. the site serves the changed files")
        want = {"/jh-microcap-observations.js": ["borrowFee", "Borrow fee, % a year (one broker, indicative)", "Shares on offer to borrow"], "/microcap-float-squeeze.html": ["<b>Borrow context:</b>"]}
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
            check(ok, "%s is served with the change" % path)

        r.section("2. what each engine has published since its deploy")
        micro, boom_doc = None, None
        try:
            micro = doc("data/microcap-float-squeeze.json")
            ctx = micro.get("borrow_context") or {}
            # found 2026-12-07 on the page: the price columns read Unavailable. Counted here on every run (not part of this change).
            outcomes, priced = {}, 0
            for x in micro.get("request_records") or []:
                priced += bool((x.get("price_evidence") or {}).get("records"))
                for a in x.get("acquisitions") or []:
                    if isinstance(a, dict):
                        k = "%s: %s%s" % (a.get("endpoint"), a.get("status"), (" (HTTP %s)" % a.get("http_status")) if a.get("http_status") else "")
                        outcomes[k] = outcomes.get(k, 0) + 1
            r.log("its price step, as it has been: %d of %d records carry price rows; what its requests met: %s" % (
                priced, len(micro.get("request_records") or []), clean(json.dumps(dict(sorted(outcomes.items(), key=lambda kv: -kv[1])[:8])))[:600]))
            if micro.get("version") != "1.2.0":
                wait("microcap float squeeze has not run since its deploy (document of version %s, generated %s); its evening run is about 22:00 UTC" % (micro.get("version"), str(micro.get("generated_at"))[:16]))
            else:
                records = micro.get("request_records") or []
                got = [x for x in records if (x.get("borrow_context") or {}).get("status") == "reading"]
                check(ctx.get("status") == "read", "microcap float squeeze 1.2.0, generated %s: borrow context %s (%s) - %s tickers asked, %s with a reading, %s at 10%% or more, %s at 50%% or more, %s scarce; table of %s" % (
                    str(micro.get("generated_at"))[:16], ctx.get("status"), ctx.get("reason"), ctx.get("requested_tickers"), ctx.get("tickers_with_reading"), ctx.get("tickers_dear"),
                    ctx.get("tickers_very_dear"), ctx.get("tickers_scarce"), (ctx.get("source") or {}).get("day")))
                check(all(x.get("borrow_rate") is None and x.get("score") is None and x.get("call") is None and x.get("sizing_eligible") is False for x in records) and micro.get("call") is None
                      and micro.get("all_qualifying") == [], "its research is as it was: no borrow rate, score, call or size on any of %d records (%d carry a reading as context)" % (len(records), len(got)))
                check("borrow_read.py" in (micro.get("source_files") or {}), "it names the shared reader among the files that made the document")
                sources = sum(1 for x in records for a in x.get("acquisitions") or [] if isinstance(a, dict) and a.get("original_ref"))
                # 2026-12-07 23:55 UTC: this check first matched the bank ENGINE's name (justhodl-borrow-bank), which the shared reader's source block says on purpose.
                # A key of the closed table is its folder with a slash; any other mention that is not the engine's name also fails.
                text = json.dumps(micro)
                keys = len(re.findall(r"borrow-bank/", text))
                other = len(re.findall(r"(?<!justhodl-)borrow-bank", text))
                where = {}

                def walk(node, trail):
                    if isinstance(node, dict):
                        for k, v in node.items():
                            walk(v, trail + [str(k)])
                    elif isinstance(node, list):
                        for v in node:
                            walk(v, trail + ["[]"])
                    elif isinstance(node, str) and "borrow-bank" in node:
                        spot = ".".join(t for t in trail if t != "[]")
                        where[spot] = where.get(spot, 0) + 1

                walk(micro, [])
                r.log("public source files referenced by its records: %d; the closed table in the document: %d key(s) named, %d mention(s) that are not the bank engine's name; the engine's name stands in these fields: %s" % (
                    sources, keys, other, clean(json.dumps(dict(sorted(where.items(), key=lambda kv: -kv[1])[:8])))[:500]))
                check(keys == 0 and other == 0 and all(spot.endswith("source.bank") for spot in where),
                      "the document names no key of the closed table (the bank engine's name is said only by the reader's source block, %d times)" % sum(where.values()))
        except Exception as e:  # noqa: BLE001
            check(False, "the microcap document could not be read: %s" % type(e).__name__)
        try:
            d = doc("data/squeeze-pretrigger.json")
            ctx = d.get("borrow_context") or {}
            if d.get("version") != "2.1.0":
                wait("squeeze pre-trigger has not run since its deploy (version %s, generated %s); its run is 23:32 UTC" % (d.get("version"), str(d.get("generated_at"))[:16]))
            else:
                boards = ctx.get("boards") or {}
                check(ctx.get("status") == "descriptive_excerpt" and boards, "squeeze pre-trigger 2.1.0, generated %s: borrow context %s, day %s, %d boards (%s), flags False: %s" % (
                    str(d.get("generated_at"))[:16], ctx.get("status"), ctx.get("day"), len(boards), ", ".join("%s %d" % (k, len(v.get("rows") or [])) for k, v in list(boards.items())[:8]),
                    all(ctx.get(f) is False for f in ("calls_eligible", "sizing_eligible", "execution_eligible", "forecast_qualified"))))
        except Exception as e:  # noqa: BLE001
            check(False, "the squeeze pre-trigger document could not be read: %s" % type(e).__name__)
        try:
            d = doc("data/asia-leads.json")
            tw = d.get("taiwan_company_sales")
            if d.get("version") != "1.5.0" or tw is None:
                wait("Asia leads has not run since its deploy (version %s, generated %s); its run is 14:01 UTC" % (d.get("version"), str(d.get("generated_at"))[:16]))
            else:
                check(tw.get("ok") is True and tw.get("research_status") == "descriptive_company_filings_context", "Asia leads 1.5.0, generated %s: Taiwan company sales ok %s (%s), month %s; %s" % (
                    str(d.get("generated_at"))[:16], tw.get("ok"), tw.get("why"), tw.get("month"), tw.get("headline")))
        except Exception as e:  # noqa: BLE001
            check(False, "the Asia leads document could not be read: %s" % type(e).__name__)
        try:
            d = doc("data/boom-stage.json")
            boom_doc = d
            pair = next((p for p in d.get("pairs") or [] if isinstance(p, dict) and p.get("id") == "TW-semis"), None)
            if d.get("version") not in ("1.8.0", "1.9.0", "1.10.0", "1.11.0"):    # 1.9.0 (the China pair, same day) carries the Taiwan leg unchanged
                wait("boom stage has not run since its deploy (version %s, generated %s); its run is 14:07 UTC" % (d.get("version"), str(d.get("generated_at") or d.get("as_of"))[:16]))
            else:
                value = (pair or {}).get("value") or {}
                context = ((pair or {}).get("context") or {}).get("taiwan_company_sales") or {}
                check(pair is not None and (context.get("month") or context.get("why")), "boom stage 1.8.0: the TW-semis pair stands on '%s' (%s%% on the year), stage %s; filed-sales context: month %s, chip companies %s%% (%s)" % (
                    value.get("src"), value.get("yoy_pct"), (pair or {}).get("stage"), context.get("month"), context.get("chip_companies_yoy_pct"), context.get("why")))
        except Exception as e:  # noqa: BLE001
            check(False, "the boom stage document could not be read: %s" % type(e).__name__)
        try:
            d = doc("data/taiwan-moea.json")
            eo, sc = d.get("export_orders") or {}, (d.get("semiconductor") or {}).get("production") or {}
            if d.get("version") != "1.1.0":
                wait("the Taiwan export-orders engine has not run since its deploy (version %s, generated %s)" % (d.get("version"), str(d.get("generated_at") or d.get("as_of"))[:16]))
            else:
                check(eo.get("latest_period") and sc.get("latest_period") and not eo.get("error") and not sc.get("error"),
                      "Taiwan export orders 1.1.0: orders %s at %s%% on the year (door: %s; %s months behind, stale %s); production %s at %s%% (door: %s; stale %s); document stale %s" % (
                          eo.get("latest_period"), eo.get("yoy_pct"), eo.get("door"), eo.get("months_behind"), eo.get("stale"), sc.get("latest_period"), sc.get("yoy_pct"), sc.get("door"), sc.get("stale"), d.get("stale")))
                r.log("its headline: %s" % clean(d.get("headline"))[:300])
                a = doc("data/apac-flows.json")
                tf = a.get("taiwan_fundamentals") or {}
                if a.get("version") != "1.2.1" or "months_behind" not in tf:
                    wait("APAC flows has not run since its deploy (version %s, generated %s)" % (a.get("version"), str(a.get("generated_at"))[:16]))
                else:
                    check(not tf.get("error") and tf.get("as_of"), "APAC flows 1.2.1: the Taiwan block is filled again - as of %s, orders %s%%, production %s%%, %s months behind, stale %s, door %s" % (
                        tf.get("as_of"), tf.get("export_orders_yoy_pct"), tf.get("semiconductor_production_yoy_pct"), tf.get("months_behind"), tf.get("stale"), tf.get("door")))
                g = doc("data/canary-grid.json")
                mine = [s for s in (g.get("signals") or []) if isinstance(s, dict) and "taiwan" in json.dumps(s).lower() and ("order" in str(s.get("name")).lower() or "semi" in str(s.get("name")).lower())]
                for s in mine[:3]:
                    r.log("canary grid: %s | available %s | %s | latest %s | stale %s" % (s.get("name"), s.get("available"), str(s.get("reason") or s.get("state") or "")[:80], s.get("latest_date"), s.get("stale")))
        except Exception as e:  # noqa: BLE001
            check(False, "the Taiwan export-orders document could not be read: %s" % type(e).__name__)

        r.section("3. microcap-float-squeeze.html in a browser")
        if fails:
            r.fail("%d checks failed before the browser step" % len(fails))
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
                    except Exception:  # noqa: BLE001
                        page.wait_for_timeout(800)
                return {}

            def open_page(width, height, mobile=False):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/microcap-float-squeeze.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                seen = {}
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    seen = look(page, BOARD)
                    if seen.get("heads"):
                        break
                return ctx, page, errs, seen

            def requests_mode(page):
                page.select_option("#mode", "requests")
                page.wait_for_timeout(900)
                return look(page, BOARD)

            ctx, page, errs, seen = open_page(1440, 900)
            check(not seen.get("gate"), "the page is open (not the landing gate): %s" % seen.get("status"))
            check("borrowFee" not in (seen.get("keys") or []), "the flows table it opens on is as it was: %s" % (seen.get("heads") or [])[:9])
            now = requests_mode(page)
            keys = now.get("keys") or []
            check(keys == ["index", "ticker", "count", "matched", "average30", "average60", "borrowFee", "borrowShares", "date", "status"],
                  "Company request coverage has the two borrow columns between the volume means and the date: %s" % (now.get("heads") or [])[6:8])
            check(now.get("foot"), "the page says under the table what the borrow columns are")
            r.log("the table: %s | first rows: %s" % (now.get("count"), json.dumps([row[:8] for row in (now.get("rows") or [])[:3]])))
            page.evaluate("() => document.getElementById('board').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["1-microcap-requests"] = page.screenshot(type="jpeg", quality=72)
            if micro is not None and micro.get("version") == "1.2.0" and (micro.get("borrow_context") or {}).get("status") == "read":
                records = micro["request_records"]
                first = records[0]
                reading = first.get("borrow_context") or {}
                row = (now.get("rows") or [[]])[0]
                expect = page_fee(reading["fee"]) if reading.get("status") == "reading" and isinstance(reading.get("fee"), (int, float)) else ("Not in the broker's file" if reading.get("status") == "not_in_the_brokers_file" else "No reading")
                check(row[1:2] == [first.get("ticker")] and (row[6:7] == [expect] or near((row[6:7] or [None])[0], reading.get("fee"))), "first record %s: fee on the page %s, in the document %s; shares on the page %s" % (row[1:2], row[6:7], expect, row[7:8]))
                fees = sorted((x["borrow_context"]["fee"], x["ticker"]) for x in records if (x.get("borrow_context") or {}).get("status") == "reading" and isinstance(x["borrow_context"].get("fee"), (int, float)))
                if fees:
                    for _ in range(2):                                      # first click sorts rising, the second falling
                        page.click("#board thead th[data-k=borrowFee]")
                        page.wait_for_timeout(700)
                    sorted_now = look(page, BOARD)
                    top = (sorted_now.get("rows") or [[]])[0]
                    check(near((top[6:7] or [None])[0], fees[-1][0]), "sorted by the fee, the dearest stands first: %s at %s%% a year (the document's highest: %s%%)" % (top[1:2], top[6:7], page_fee(fees[-1][0])))
                    page.evaluate("() => document.getElementById('board').scrollIntoView({ block: 'start' })")
                    page.wait_for_timeout(400)
                    shots["2-microcap-dearest-first"] = page.screenshot(type="jpeg", quality=72)
            else:
                wait("the browser check of the figures waits for the engine's first run with the borrow step; the columns themselves are drawn (no reading yet in every row: %s)" % ((now.get("rows") or [[None] * 8])[0][6:8]))
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            ctx, page, errs, seen = open_page(390, 844, mobile=True)
            before = seen.get("wide", 0) or 0
            now = requests_mode(page)
            check("borrowFee" in (now.get("keys") or []) and now.get("wide", 9999) <= max(1, before) and not errs,
                  "on a phone: the columns are there and the page is no wider than it was on its first table (sideways %s px there, %s px here), no script error" % (before, now.get("wide")))
            page.evaluate("() => document.getElementById('mode').scrollIntoView({ block: 'start' })")
            page.wait_for_timeout(400)
            shots["3-microcap-phone"] = page.screenshot(type="jpeg", quality=68)
            ctx.close()

            if boom_doc is not None and boom_doc.get("version") in ("1.8.0", "1.9.0", "1.10.0", "1.11.0"):
                r.section("4. boom-stage.html: the TW-semis pair's row")
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/boom-stage.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                row = None
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    row = look(page, "() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === 'TW-semis'); return tr ? [...tr.children].map(c => c.innerText.trim().slice(0, 200)) : null; }")
                    if row:
                        break
                pair = next((p for p in boom_doc.get("pairs") or [] if isinstance(p, dict) and p.get("id") == "TW-semis"), {})
                src = str((pair.get("value") or {}).get("src") or "")
                check(bool(row) and src[:40] in " ".join(row or []), "the page's TW-semis row reads the document's value source: %s" % (row or [])[:7])
                page.evaluate("() => { const tr = [...document.querySelectorAll('#boom-pairs tr')].find(t => t.children[0] && t.children[0].innerText.trim() === 'TW-semis'); if (tr) tr.scrollIntoView({ block: 'center' }); }")
                page.wait_for_timeout(400)
                shots["4-boom-stage-tw-semis"] = page.screenshot(type="jpeg", quality=72)
                check(not errs, "no script error on boom-stage.html%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            browser.close()

        r.section("Screenshots")
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
            r.log("screenshot %s: %s bytes" % (k, format(len(img), ",")))

        r.section("Verdict")
        if fails:
            r.fail("%d checks failed" % len(fails))
        elif waiting:
            r.ok("nothing failed; %d engines have not had their own run yet" % len(waiting))
        else:
            r.ok("all engines have run with the new code and the page is proven in a browser")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
