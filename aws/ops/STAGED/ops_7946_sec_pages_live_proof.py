#!/usr/bin/env python3
"""ops 7946 - read only, re-runnable: the SEC filing pages work live in a real browser.

Khalid, 2026-12-14: get the important information out of the 10-K/10-Q, 13F, 8-K and 13D files into the engines and
pages that need them. Pages: insider-desk, fund-filings, private-markets, filing-activity, activist-13d.

For each page: the data file it reads is public and fresh, the page draws its charts (svg with marks), its tables have
rows, its status line shows no failure, nothing runs off the side, no script error. One picture per page.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7946_sec_pages_live_proof"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
S3 = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/"
# page, prefix of its element ids, data file, min charts drawn, min table rows, a text the page must show
PAGES = [
    ("insider-desk.html", "ih-", "data/insider-history.json", 3, 20, None),
    ("fund-filings.html", "ff-", "data/sec-money-funds.json", 3, 20, None),
    ("private-markets.html", "pm-", "data/private-markets.json", 4, 20, None),
    ("filing-activity.html", "fa-", "data/filing-activity.json", 6, 20, None),
    ("activist-13d.html", "", "data/activist-13d.json", 0, 3, "EVERY OTHER NEW 13D"),
]
LOOK = """(pre) => {
  const els = pre ? [...document.querySelectorAll('[id^="' + pre + '"]')] : [document.body];
  const svgs = new Set(); els.forEach(e => e.querySelectorAll('svg').forEach(s => svgs.add(s)));
  const drawn = [...svgs].filter(s => s.getBoundingClientRect().width > 120 && s.querySelectorAll('path,polyline,rect,circle').length >= 3).length;
  const rows = document.querySelectorAll('table tbody tr, table tr').length;
  const status = els.filter(e => /status/.test(e.id)).map(e => (e.innerText || '').trim()).join(' | ');
  const text = document.body.innerText || '';
  return { drawn, rows, status: status.slice(0, 400), loading: /^\\s*loading/i.test(status),
    bad: /could not|failed to|error loading|not reachable/i.test(status), len: text.length, text: text.slice(0, 20000),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as resp:
        return resp.read()


def main():
    from ops_report import report
    A = load("ops_6846")
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7946 - SEC filing pages, live in a real browser (read only)")
        r.section("1. the data files")
        for pg, _, key, _, _, _ in PAGES:
            try:
                d = json.loads(fetch(S3 + key + "?t=%d" % (time.time() * 1000)))
                stamp = d.get("generated_at") or d.get("as_of") or d.get("updated_at")
                r.log("%s: %s, engine %s %s" % (key, stamp, d.get("engine"), d.get("version")))
                check(bool(stamp), "%s is public and stamped %s" % (key, stamp))
            except Exception as e:  # noqa: BLE001
                check(False, "%s not readable: %s" % (key, str(e)[:160]))

        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            r.section("2. the pages")
            for i, (pg, pre, key, min_charts, min_rows, must) in enumerate(PAGES):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                t0 = time.time()
                page.goto("%s/%s?nocache=%d" % (BASE, pg, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(90):
                    page.wait_for_timeout(500)
                    try:
                        x = page.evaluate(LOOK, pre)
                    except Exception:  # noqa: BLE001
                        continue
                    if x.get("drawn", 0) >= min_charts and x.get("rows", 0) >= min_rows and not x.get("loading") and (not must or must in x.get("text", "")):
                        break
                secs = time.time() - t0
                page.wait_for_timeout(1500)
                try:
                    x = page.evaluate(LOOK, pre) or x
                except Exception:  # noqa: BLE001
                    pass
                r.log("%s: %s charts drawn, %s table rows, %.1f s; status: %s" % (pg, x.get("drawn"), x.get("rows"), secs, x.get("status")))
                check(x.get("drawn", 0) >= min_charts, "%s: %s charts drawn (need %s)" % (pg, x.get("drawn"), min_charts))
                check(x.get("rows", 0) >= min_rows, "%s: %s table rows (need %s)" % (pg, x.get("rows"), min_rows))
                check(not x.get("bad"), "%s: status shows no failure" % pg)
                if must:
                    check(must in x.get("text", ""), "%s shows %r" % (pg, must))
                check(x.get("wide", 1) <= 0, "%s: nothing off the side (%s px)" % (pg, x.get("wide")))
                check(not errs, "%s: no script error%s" % (pg, (": " + "; ".join(errs[:3])) if errs else ""))
                try:
                    shots["%02d-%s" % (i + 1, pg.replace(".html", ""))] = page.screenshot(type="jpeg", quality=50)
                except Exception as e:  # noqa: BLE001
                    r.log("picture of %s failed: %s" % (pg, str(e)[:120]))
                ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for j in range(0, len(b64), 3000):
                r.lines.append(b64[j:j + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), pages=len(PAGES), screenshots=len(shots))
        if not fails:
            r.ok("all SEC filing pages draw live")
    sys.exit(0)


if __name__ == "__main__":
    main()
