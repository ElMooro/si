#!/usr/bin/env python3
"""ops 7319 - read only, re-runnable: the rents and housing reading after its runs, and its page in a real browser.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing;
2026-12-06 23:22 CT: "Give me direct links to view these different data".

  1. the reading as it stands (month, figures, problems of the last run) and the engine's own daily run
     (16:40 UTC; a run that has not happened yet is reported as waiting, not as a failure)
  2. the site serves the page's files
  3. rents-housing.html in a browser: eight tiles with the document's figures, four gauges, eight charts with their end
     figures inside, the hover line reads a month, the month-by-month table opens whole, every publisher is credited
     (Realtor.com with a link to its data library); a phone shows the page whole

Screenshots are embedded as SHOT blocks. Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7319_rents_housing_own_runs_and_page_proof"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const q = s => [...document.querySelectorAll(s)], t = id => (document.getElementById(id) || {}).innerText || '';
  return { status: t('rh-status').slice(0, 420), tiles: q('#rh-tiles .rh-tile').map(e => e.innerText.replace(/\\n+/g, ' | ')), meters: q('.rh-meter i').map(i => i.style.left),
    charts: q('svg.rh-chart').map(s => ({ id: s.getAttribute('data-rh-chart'), box: s.getAttribute('viewBox'), lines: s.querySelectorAll('polyline').length,
      ends: [...s.querySelectorAll('text.rh-val')].map(x => x.textContent), past: Math.max(-999, ...[...s.querySelectorAll('text.rh-val')].map(x => { const b = x.getBBox(); return Math.round(b.x + b.width - Number(s.getAttribute('data-w'))); })) })),
    figures: q('#rh-figures tbody tr').length, first: [...(document.querySelector('#rh-figures tbody tr') || { children: [] }).children].map(c => c.innerText.trim()), count: t('rh-figures-count'),
    credits: q('.rh-credits li').map(l => l.innerText.slice(0, 70)), links: q('#rh-sources a').map(a => a.href), gate: document.documentElement.classList.contains('jh-landing-on'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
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


def signed(v, n):
    return "–" if v is None else ("+" if v > 0 else "−" if v < 0 else "") + ("%." + str(n) + "f") % abs(v) + "%"


def main():
    import boto3
    from ops_report import report
    A = load("ops_6846")
    s3 = boto3.client("s3", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7319 - rents and housing: the engine's runs and its page (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. the reading and the engine's own run")
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="data/rents-housing.json")["Body"].read()
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception as e:  # noqa: BLE001
            check(False, "the reading could not be read: %s" % type(e).__name__)
            raise SystemExit(1)
        check(doc.get("ok") and doc.get("schema") == "rents-housing.v1", "the reading, generated %s: %s" % (str(doc.get("generated_at"))[:16], doc.get("headline")))
        check(not doc.get("stale") and (doc.get("months_behind") or 0) <= 3 and not doc.get("stale_series"), "its month %s is %s months behind today; stale %s; stale series %s" % (
            doc.get("month"), doc.get("months_behind"), doc.get("stale"), doc.get("stale_series")))
        if doc.get("problems"):
            r.warn("problems at its last run: %s" % clean(json.dumps(doc.get("problems"), ensure_ascii=False))[:500])
        made = datetime.strptime(doc["generated_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        if made.strftime("%H:%M") in ("16:40", "16:41", "16:42", "16:43"):
            check((now - made).total_seconds() < 26 * 3600, "its own daily run wrote it at %s UTC" % made.strftime("%Y-%m-%d %H:%M"))
        else:
            waiting.append("the engine's own run")
            r.warn("waiting: its own run is daily 16:40 UTC; this reading is of %s UTC (the first one, by hand)" % made.strftime("%Y-%m-%d %H:%M"))
        r.log("held: %s; %d publishers; bridged months %s" % (clean(json.dumps(doc.get("held"))), len(doc.get("sources") or []), doc.get("bridged_months")))

        r.section("2. the site serves the page's files")
        want = {"/rents-housing.html": ['id="rh-tiles"', "jh-rents-housing.js"], "/jh-rents-housing.js": ["chartData", "#c98500", "#3987e5", "#d95926", "rh-key"], "/data/rents-housing.json": ['"schema":"rents-housing.v1"']}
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
            check(ok, "%s is served%s" % (path, " (and the data colours were left as they are by the site's build)" if path.endswith(".js") else ""))
        if fails:
            r.fail("%d checks failed before the browser step" % len(fails))
            raise SystemExit(1)

        r.section("3. rents-housing.html in a browser")
        index = doc["rents"]["price_index"]
        listings, values, mortgage = doc["housing"]["listings"], doc["housing"]["values"], doc["housing"]["mortgage_rate"]
        expect = [signed(index["rent"]["yoy_pct"], 1), signed(index["oer"]["yoy_pct"], 1), None, "%.1f%%" % doc["rents"]["vacancy"]["rental_pct"], signed(listings["active"]["yoy_pct"], 1),
                  "%.1f%%" % listings["price_cuts"]["share_pct"], signed(values["zillow"]["yoy_pct"], 1), "%.2f%%" % mortgage["pct"]]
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

            def opened(width, height, mobile=False):
                ctx = browser.new_context(viewport={"width": width, "height": height}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto("%s/rents-housing.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                seen = {}
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    seen = look(page, LOOK)
                    if len(seen.get("tiles") or []) == 8 and len(seen.get("charts") or []) == 8:
                        break
                return ctx, page, errs, seen

            def to(page, selector):
                page.evaluate("s => { const e = document.querySelector(s); if (e) e.scrollIntoView({ block: 'start' }); }", selector)
                page.wait_for_timeout(350)

            ctx, page, errs, seen = opened(1440, 900)
            check(not seen.get("gate") and "newest month of the price index" in (seen.get("status") or ""), "the page is open (not the landing gate): %s" % (seen.get("status") or "")[:300])
            tiles = [t.split(" | ") for t in seen.get("tiles") or []]
            check(len(tiles) == 8 and all(e is None or (len(t) > 1 and t[1] == e) for t, e in zip(tiles, expect)), "eight tiles with the document's figures: %s" % [(t[0], t[1]) for t in tiles if len(t) > 1])
            check(len(seen.get("meters") or []) == 4, "four gauges of where a figure stands in its own history: %s" % seen.get("meters"))
            charts = {c["id"]: c for c in seen.get("charts") or []}
            check(set(charts) == {"rent", "pace", "leases", "vacancy", "listings", "cuts", "values", "mortgage"} and all(c["lines"] >= 1 for c in charts.values()),
                  "eight charts are drawn: %s" % {k: (c["box"], c["lines"]) for k, c in charts.items()})
            check(all(c["past"] <= 0 and c["ends"] for c in charts.values()), "every end figure is inside its chart: %s; they read %s" % ({k: c["past"] for k, c in charts.items()}, {k: c["ends"] for k, c in charts.items()}))
            shots["1-rents-top"] = page.screenshot(type="jpeg", quality=72)
            to(page, "#s-rent")
            box = page.query_selector('svg[data-rh-chart="rent"]').bounding_box()
            page.mouse.move(box["x"] + box["width"] * 0.55, box["y"] + box["height"] * 0.5)
            page.wait_for_timeout(300)
            tip = look(page, "() => (document.querySelector('[data-rh-tip=\"rent\"]') || {}).innerText || ''")
            check(bool(re.search(r"(January|February|March|April|May|June|July|August|September|October|November|December) \d{4}", tip)) and "Rent of primary residence" in tip, "the hover line reads a month: %s" % tip.replace("\n", " | ")[:200])
            shots["2-rents-price-index"] = page.screenshot(type="jpeg", quality=72)
            to(page, "#s-leases")
            shots["3-rents-leases-and-for-sale"] = page.screenshot(type="jpeg", quality=72)
            to(page, "#s-values")
            shots["4-rents-values-and-figures"] = page.screenshot(type="jpeg", quality=72)
            check(seen.get("figures") == 24 and (seen.get("first") or [""])[0].startswith(("Dec", "Nov", "Oct", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep")), "the figures table shows the newest 24 months: first row %s (%s)" % (seen.get("first"), seen.get("count")))
            page.click("#rh-figures-open")
            page.wait_for_timeout(500)
            rows = look(page, "() => document.querySelectorAll('#rh-figures tbody tr').length")
            check(rows == len(doc["history"]), "Open the whole history: %s rows of %d months" % (rows, len(doc["history"])))
            to(page, "#s-sources")
            credits, links = seen.get("credits") or [], seen.get("links") or []
            check(len(credits) == len(doc["sources"]) and any(c.startswith("Realtor.com") for c in credits) and any(c.startswith("Zillow") for c in credits) and "https://www.realtor.com/research/data/" in links,
                  "every publisher is credited, Realtor.com with its data library's address: %s" % [c.split(" - ")[0] for c in credits])
            shots["5-rents-sources"] = page.screenshot(type="jpeg", quality=72)
            check((seen.get("wide") or 0) <= 2 and not errs, "no sideways scroll at desk width (%s px) and no script error%s" % (seen.get("wide"), (": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            ctx, page, errs, seen = opened(390, 844, mobile=True)
            charts = {c["id"]: c for c in seen.get("charts") or []}
            check(len(seen.get("tiles") or []) == 8 and len(charts) == 8 and (seen.get("wide") or 0) <= 2 and not errs,
                  "on a phone: eight tiles, eight charts, no sideways scroll of the page (%s px), no script error%s" % (seen.get("wide"), (": " + "; ".join(errs[:3])) if errs else ""))
            check(all(c["past"] <= 0 and int(c["box"].split()[2]) <= 400 for c in charts.values()), "on a phone each chart is drawn at the phone's own width, end figures inside: %s" % {k: (c["box"], c["past"]) for k, c in charts.items()})
            shots["6-rents-phone-top"] = page.screenshot(type="jpeg", quality=66)
            to(page, "#s-leases")
            shots["7-rents-phone-leases"] = page.screenshot(type="jpeg", quality=66)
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
            r.ok("the reading is current and the page works in a browser; the engine's own run has not happened yet")
        else:
            r.ok("the reading is current, written by the engine's own run, and the page works in a browser")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
