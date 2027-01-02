#!/usr/bin/env python3
"""ops 7218 - read only: the repaired engines' pages on the live site, in a real browser. Re-runnable.

2026-12-03: justhodl-china-liquidity publishes again after three weeks. Its page is the "China monetary and price
research" section of macro-leads.html. A fresh document in the bucket is not the same as a page that shows it, so
this op opens the page as a signed-in visitor would see it, waits for the section, and uses its controls:

  1. the section shows the document published today (its date, eleven series, the count of observations)
  2. choosing another series changes the definition and the table; "Next 100" pages through it
  3. the whole packet opens under the details control
  4. no script error on the page

Nothing is written, nothing is invoked. The sign-in held in the browser is made up (no account is touched).
"""
from pathlib import Path
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7218_repaired_engines_live_look"
BUCKET = "justhodl-dashboard-live"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CHINA = """() => { const t = id => { const e = document.getElementById(id); return e ? e.textContent.trim() : null; };
  const rows = sel => document.querySelectorAll(sel).length, c = document.getElementById('china-choice');
  return { status: t('china-calendar-status'), series: rows('#china-series table tbody tr') || rows('#china-series tr'), definition: t('china-definition'),
    months: rows('#china-months table tbody tr') || rows('#china-months tr'), count: t('china-row-count'), options: c ? c.options.length : 0, chosen: c ? c.value : null,
    next_off: (document.getElementById('china-next') || {}).disabled, prev_off: (document.getElementById('china-prev') || {}).disabled,
    first: (document.querySelector('#china-series tr:nth-child(2)') || document.querySelector('#china-series tbody tr') || {}).innerText || null,
    original: (t('china-original') || '').length, gate: document.documentElement.classList.contains('jh-landing-on') }; }"""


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
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)

        r.heading("ops 7218 - the repaired engines' pages on the live site, in a real browser (read only)")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/china-liquidity.json")["Body"].read())
        stamp = str(doc.get("generated_at"))
        series = (doc.get("measurement_review") or {}).get("series") or {}
        r.log("the document in the bucket: generated_at %s, %d series reviewed, contract %s" % (stamp[:19], len(series), doc.get("contract")))
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
            ctx.add_init_script("try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            page.goto("%s/macro-leads.html?t=%d#china-calendar" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)

            r.section("1. macro-leads.html - China monetary and price research")
            page.wait_for_timeout(3000)             # the sign-in script may reload the page once
            seen = {}
            for _ in range(40):
                try:
                    seen = page.evaluate(CHINA)
                except Exception:                    # a navigation in flight: look again
                    seen = {}
                if seen.get("status") and "Loading" not in seen["status"] and seen.get("series"):
                    break
                page.wait_for_timeout(1000)
            r.log("address after loading: %s" % page.url.split("?")[0])
            r.log("status line: %s" % seen.get("status"))
            check(not seen.get("gate"), "the page is open (not the landing gate)")
            check(bool(seen.get("status")) and stamp[:10] in (seen.get("status") or ""), "the section shows the document published %s (page says: %s)" % (stamp[:10], (seen.get("status") or "")[:60]))
            check("11 separate candidate series" in (seen.get("status") or "") and seen.get("options") == 11, "eleven series on the page (selector has %s)" % seen.get("options"))
            check((seen.get("series") or 0) >= 11, "the series table has its rows (%s)" % seen.get("series"))
            r.log("first series row: %s" % str(seen.get("first"))[:230].replace("\n", " | ").replace("\t", " | "))
            r.log("observations shown: %s; definition: %s" % (seen.get("count"), str(seen.get("definition"))[:150]))

            r.section("2. its controls")
            first = dict(seen)
            values = page.evaluate("() => [...document.getElementById('china-choice').options].map(o => o.value)")
            target = next((v for v in values if v != first.get("chosen")), None)
            if target:
                page.select_option("#china-choice", target)
                page.wait_for_timeout(700)
            second = page.evaluate(CHINA)
            check(bool(target) and second.get("chosen") == target and second.get("definition") != first.get("definition"),
                  "choosing %s changes the definition (%s)" % (target, str(second.get("definition"))[:90]))
            check((second.get("months") or 0) > 1, "its observations are listed (%s rows; %s)" % (second.get("months"), second.get("count")))
            long = None
            for v in values:
                page.select_option("#china-choice", v)
                page.wait_for_timeout(300)
                now = page.evaluate(CHINA)
                if now.get("next_off") is False:
                    long = (v, now)
                    break
            if long:
                page.click("#china-next")
                page.wait_for_timeout(500)
                after = page.evaluate(CHINA)
                check(after.get("count") != long[1].get("count") and after.get("prev_off") is False, "Next 100 pages on for %s: %s -> %s" % (long[0], long[1].get("count"), after.get("count")))
                page.click("#china-prev")
                page.wait_for_timeout(400)
                check(page.evaluate(CHINA).get("count") == long[1].get("count"), "Previous 100 comes back to %s" % long[1].get("count"))
            else:
                r.log("no series has more than 100 observations on the page: paging not exercised")

            r.section("3. the whole packet")
            page.evaluate("() => { const d = document.getElementById('china-details'); d.open = true; d.dispatchEvent(new Event('toggle')); }")
            page.wait_for_timeout(1500)
            size = page.evaluate(CHINA).get("original") or 0
            check(size > 100000, "the complete packet opens under the details control (%s characters)" % format(size, ","))

            r.section("4. script errors")
            check(not errs, "no script error on the page%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()
        r.kv(problems=len(fails), document_date=stamp[:10], series=len(series))
        if not fails:
            r.ok("the China section shows today's document and its controls work: %s/macro-leads.html#china-calendar" % BASE)


if __name__ == "__main__":
    main()
