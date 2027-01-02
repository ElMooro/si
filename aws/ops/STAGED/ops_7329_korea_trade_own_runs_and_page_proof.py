#!/usr/bin/env python3
"""ops 7329 - read only, re-runnable: the Korea trade bank's runs, its reading, and korea-trade.html in a real browser.

Khalid, 2026-12-07 08:57 CT: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no
stage. I have not looked into why. Do this"

  1. the bank's runs of the last thirty hours (start, seconds, memory; error lines counted, never copied), its state
     and its reading: month, how far behind, semiconductors, which months are read and which are still to come
  2. the site serves the page and its script
  3. korea-trade.html in a browser at desk and phone widths: the status line, six tiles, four charts, the product,
     region and month tables, the ministry's credit and links; nothing wider than the screen; no script error
     (screenshots 1-korea-top, 2-korea-charts, 3-korea-products, 4-korea-figures, 5-korea-phone-top, 6-korea-phone-charts)

Nothing is written; no function is run; the ministry is not asked; no key is read.
"""
from datetime import datetime, timedelta, timezone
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
NAME = "ops_7329_korea_trade_own_runs_and_page_proof"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-korea-trade"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const q = s => [...document.querySelectorAll(s)];
  return { status: (document.getElementById('kt-status') || {}).innerText, tiles: q('#kt-tiles .kt-tile').map(e => e.innerText.replace(/\\n+/g, ' | ')),
    charts: q('svg.kt-chart').map(s => ({ id: s.getAttribute('data-kt-chart'), box: s.getAttribute('viewBox'), lines: s.querySelectorAll('polyline').length,
      ends: [...s.querySelectorAll('text.kt-val')].map(x => x.textContent), past: Math.max(-999, ...[...s.querySelectorAll('text.kt-val')].map(x => { const b = x.getBBox(); return Math.round(b.x + b.width - Number(s.getAttribute('data-w'))); })) })),
    items: q('#kt-items tbody tr').length, item1: [...(document.querySelector('#kt-items tbody tr') || { children: [] }).children].map(c => c.innerText.trim()),
    regions: q('#kt-regions tbody tr').length, rows: q('#kt-figures tbody tr').length, first: [...(document.querySelector('#kt-figures tbody tr') || { children: [] }).children].map(c => c.innerText.trim()),
    missing: q('#kt-figures tr.kt-missing').length, count: (document.getElementById('kt-figures-count') || {}).innerText, links: q('#kt-sources a').map(a => a.href),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth }; }"""


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def small(value, most=700):
    return clean(json.dumps(value, ensure_ascii=False, default=str))[:most]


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
    logs = boto3.client("logs", region_name="us-east-1")
    fails, waiting, shots = [], [], {}
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        def wait(text):
            waiting.append(text)
            r.warn("waiting: " + clean(text)[:500])

        def doc(key):
            obj = s3.get_object(Bucket=BUCKET, Key=key)
            raw = obj["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), obj["LastModified"]

        r.heading("ops 7329 - the Korea trade bank: its runs, its reading, its page (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the bank")
        runs, errors = [], 0
        try:
            pages = logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(hours=30)).timestamp() * 1000),
                                                                     filterPattern='?"REPORT RequestId" ?"[ERROR]" ?"Task timed out"', PaginationConfig={"MaxItems": 200})
            for page in pages:
                for ev in page.get("events") or []:
                    m = ev.get("message") or ""
                    if m.startswith("REPORT RequestId"):
                        d, mem = re.search(r"Duration: ([\d.]+) ms", m), re.search(r"Max Memory Used: (\d+) MB", m)
                        secs = float(d.group(1)) / 1000 if d else 0.0
                        runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc) - timedelta(seconds=secs), secs, mem.group(1) if mem else None))
                    else:
                        errors += 1
        except Exception as exc:  # noqa: BLE001
            r.log("its log was not read (%s)" % type(exc).__name__)
        runs.sort()
        own = [x for x in runs if x[0].strftime("%H:%M") in ("03:20", "03:21", "03:22")]
        r.log("runs in thirty hours: %s; error or timeout lines %d" % (["%s %.0f s %s MB" % (a.strftime("%m-%d %H:%M"), b, c) for a, b, c in runs], errors))
        check(errors == 0, "no error or timeout line in its log")
        if not own:
            wait("the bank has not had its own scheduled run yet (03:20 UTC)")
        reading, when = {}, None
        try:
            reading, when = doc("data/korea-trade.json")
            state, _ = doc("data/warm/korea-trade/_state.json")
            r.log("state: %s" % small({k: state.get(k) for k in ("at", "version", "requests", "read", "months", "newest")}))
            tried = state.get("tried") or {}
            if tried:
                r.log("months it could not read (tries): %s" % small({m: (v.get("n"), str(v.get("why"))[:110]) for m, v in sorted(tried.items(), reverse=True)[:8]}, 1300))
        except Exception as exc:  # noqa: BLE001
            check(False, "the reading or the state could not be read: %s" % type(exc).__name__)
        if reading:
            age = (now - datetime.fromisoformat(str(reading.get("generated_at")).replace("Z", "+00:00"))).total_seconds() / 3600
            check(reading.get("ok") and reading.get("schema") == "korea-trade.v1" and not reading.get("stale") and age < 26,
                  "the reading (made %.1f hours ago): %s" % (age, reading.get("headline")))
            r.log("month %s, %s month(s) behind; chips %s" % (reading.get("month"), reading.get("months_behind"), small(reading.get("chips"), 400)))
            hist = reading.get("history") or []
            r.log("record: %d months %s .. %s (%d exact); months read %d; listed and not read yet %d; notes %d" % (
                len(hist), hist[0]["m"] if hist else None, hist[-1]["m"] if hist else None, sum(1 for h in hist if h.get("exact")), len(reading.get("months_read") or []),
                len(reading.get("months_listed_not_read") or []), len(reading.get("problems") or [])))
            share = [h.get("share") for h in hist if isinstance(h.get("share"), (int, float))]
            check(all(7 <= s <= 75 for s in share), "every month's semiconductor share is a believable share of exports (%s .. %s%%)" % (min(share) if share else None, max(share) if share else None))

        r.section("2. the site serves the page")
        page_text, script = fetch(BASE + "/korea-trade.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/jh-korea-trade.js?t=%d" % (time.time() * 1000))
        check('id="kt-tiles"' in page_text and "justhodl-korea-trade" in page_text, "korea-trade.html is served (%d bytes)" % len(page_text))
        check("JHKoreaTrade" in script and "data/korea-trade.json" in script, "jh-korea-trade.js is served (%d bytes)" % len(script))

        r.section("3. korea-trade.html in a browser")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for tag, (w, h, mobile) in (("desk", (1440, 900, False)), ("phone", (390, 844, True))):
                ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/korea-trade.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)
                seen = {}
                for _ in range(40):
                    page.wait_for_timeout(1000)
                    try:
                        seen = page.evaluate(LOOK)
                    except Exception:  # noqa: BLE001
                        seen = {}
                    if seen.get("tiles") or "No reading yet" in str(seen.get("status")):
                        break
                r.log("%s: status %s" % (tag, clean(seen.get("status"))[:300]))
                if reading.get("ok"):
                    check(str(reading.get("month")) and len(seen.get("tiles") or []) >= 5 and "%.1f" % reading["chips"]["usd_bn"] in " ".join(seen.get("tiles") or []),
                          "%s: the tiles read the document: %s" % (tag, (seen.get("tiles") or [])[:6]))
                    charts = seen.get("charts") or []
                    check(len(charts) >= 3 and all(c["lines"] >= 1 for c in charts) and all(c["past"] <= 0 for c in charts),
                          "%s: %d charts drawn, every end figure inside its drawing: %s" % (tag, len(charts), [(c["id"], c["box"], c["lines"], c["ends"][:2], c["past"]) for c in charts]))
                    check(seen.get("items", 0) >= 3 and seen.get("rows", 0) >= 6, "%s: products %s rows (first %s), regions %s rows, months %s rows (%s; %s not read), first %s" % (
                        tag, seen.get("items"), seen.get("item1"), seen.get("regions"), seen.get("rows"), seen.get("count"), seen.get("missing"), seen.get("first")))
                    check(all(str(u).startswith("https://www.motir.go.kr/") for u in seen.get("links") or ["x"]) and len(seen.get("links") or []) >= 1, "%s: the ministry is linked: %s" % (tag, seen.get("links")))
                else:
                    wait("%s: the page says there is no reading yet" % tag)
                check((seen.get("wide") or 0) <= 1, "%s: nothing is wider than the screen (%s px over)" % (tag, seen.get("wide")))
                check(not errs, "%s: no script error%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
                names = (("1-korea-top", None), ("2-korea-charts", "#s-chips"), ("3-korea-products", "#s-items"), ("4-korea-figures", "#s-figures")) if tag == "desk" else (("5-korea-phone-top", None), ("6-korea-phone-charts", "#s-chips"))
                for name, sel in names:
                    try:
                        page.evaluate("s => s ? document.querySelector(s).scrollIntoView({block:'start'}) : window.scrollTo(0, 0)", sel)
                        page.wait_for_timeout(300)
                        shots[name] = page.screenshot(type="jpeg", quality=70)
                    except Exception as exc:  # noqa: BLE001
                        r.log("screenshot %s not taken (%s)" % (name, type(exc).__name__))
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
            r.ok("nothing failed; waiting: %d" % len(waiting))
        else:
            r.ok("the bank has run on its own schedule and the page is proven in a browser")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
