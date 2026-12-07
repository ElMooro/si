#!/usr/bin/env python3
"""ops 7334 - read only, re-runnable: the fundamentals history engine's runs, what it keeps, and its page in a browser.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.
CLAUDE.md, rule 5: a page is not proven until a real browser has opened it.

  1. the engine: its runs of the last thirty hours (its own is 08:10 UTC), errors, what the index says
  2. the site serves the page and its script
  3. fundamentals-history.html in a browser at a desk's and a phone's width: Apple opens by default, the tiles are
     the document's figures, the charts draw, quarters and "as first filed" switch, the statements and the list of
     companies fill, another company opens from a click, an unknown ticker is answered plainly; screenshots

Nothing is written, no function is run, no key is read. The APPLY op is ops 7333 (never re-run).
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
NAME = "ops_7334_fundamentals_history_own_runs_and_page_proof"
BUCKET, FN = "justhodl-dashboard-live", "justhodl-fundamentals-history"
FOLDER = "data/warm/fundamentals-history/"
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
LOOK = """() => { const q = s => [...document.querySelectorAll(s)];
  return { status: (document.getElementById('fh-status') || {}).innerText, ticker: document.body.getAttribute('data-fh-ticker'),
    tiles: q('#fh-tiles .fh-tile').map(e => e.innerText.replace(/\\n+/g, ' | ')),
    charts: q('svg.fh-chart').map(s => ({ id: s.getAttribute('data-fh-chart'), box: s.getAttribute('viewBox'), bars: s.querySelectorAll('path.fh-bar').length, worked: s.querySelectorAll('path.fh-worked').length,
      lines: s.querySelectorAll('polyline').length, ends: [...s.querySelectorAll('text.fh-val')].map(x => x.textContent),
      past: Math.max(-999, ...[...s.querySelectorAll('text.fh-val')].map(x => { const b = x.getBBox(); return Math.round(b.x + b.width - Number(s.getAttribute('data-w'))); })) })),
    stmt: { rows: q('#fh-statement tbody tr').length, cols: q('#fh-statement thead th').length, last: q('#fh-statement thead th').slice(-2).map(t => t.innerText),
      first: [...(document.querySelector('#fh-statement tbody tr') || { children: [] }).children].map(c => c.innerText.trim()).slice(-3), re: q('#fh-statement td.fh-re').length, wo: q('#fh-statement td.fh-wo').length,
      count: (document.getElementById('fh-statement-count') || {}).innerText },
    changes: { rows: q('#fh-changes tbody tr').length, count: (document.getElementById('fh-changes-count') || {}).innerText },
    tags: { rows: q('#fh-tags tbody tr').length, splits: q('#fh-tags li').length },
    index: { tiles: q('#fh-index-tiles .fh-tile').map(e => e.innerText.replace(/\\n+/g, ' | ')), rows: q('#fh-index tbody tr').length, count: (document.getElementById('fh-index-count') || {}).innerText,
      first: [...(document.querySelector('#fh-index tbody tr') || { children: [] }).children].map(c => c.innerText.trim()).slice(0, 6) },
    sources: q('#fh-sources li').length, links: q('#fh-sources a').map(a => a.href), score: q('#fh-sources table tbody tr').length,
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, title: document.title }; }"""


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

        r.heading("ops 7334 - fundamentals history: its runs, what it keeps, its page (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the engine")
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
        own = [x for x in runs if x[0].strftime("%H:%M") in ("08:10", "08:11", "08:12")]
        r.log("runs in thirty hours: %s; error or timeout lines %d" % (["%s %.0f s %s MB" % (a.strftime("%m-%d %H:%M"), b, c) for a, b, c in runs], errors))
        check(errors == 0, "no error or timeout line in its log")
        if not own:
            wait("the engine has not had its own scheduled run yet (08:10 UTC)")
        index, apple = {}, {}
        try:
            index, when = doc("data/fundamentals-history.json")
            apple, _ = doc(FOLDER + "t/AAPL.json.gz")
        except Exception as exc:  # noqa: BLE001
            check(False, "the index or a company could not be read: %s" % type(exc).__name__)
        if index:
            c = index.get("counts") or {}
            age = (now - datetime.fromisoformat(str(index.get("generated_at")).replace("Z", "+00:00"))).total_seconds() / 3600
            check(index.get("ok") and index.get("schema") == "fundamentals-history-index.v1" and c.get("companies", 0) >= 3000 and age < 26,
                  "the index (made %.1f hours ago): %s companies, %s fiscal years, %s quarters; %s waiting; run %s" % (
                      age, format(c.get("companies", 0), ","), format(c.get("fiscal_years", 0), ","), format(c.get("quarters", 0), ","), c.get("waiting_for_the_next_run"), small(index.get("run"), 300)))
            r.log("by years held %s; without a history %s" % (small((index.get("depth") or {}).get("companies_by_years_held")), small(index.get("without_a_history"), 400)))
            score = (index.get("beside_the_paid_source") or {}).get("lines") or {}
            r.log("beside the paid source: %s" % small({k: "%d of %d within 1%%" % (v["within_1"], v["n"]) for k, v in score.items()}, 900))

        r.section("2. the site serves the page")
        page_text, script = fetch(BASE + "/fundamentals-history.html?t=%d" % (time.time() * 1000)), fetch(BASE + "/jh-fundamentals-history.js?t=%d" % (time.time() * 1000))
        check('id="fh-tiles"' in page_text and "justhodl-fundamentals-history" in page_text, "fundamentals-history.html is served (%d bytes)" % len(page_text))
        check("JHFundamentalsHistory" in script and "data/fundamentals-history.json" in script, "jh-fundamentals-history.js is served (%d bytes)" % len(script))

        r.section("3. fundamentals-history.html in a browser")
        ref = (re.search(r"https://([a-z0-9]+)\.supabase\.co", fetch(BASE + "/auth-config.js?t=%d" % (time.time() * 1000))) or [None, "none"])[1]
        held = "try { localStorage.setItem('sb-%s-auth-token', JSON.stringify({access_token:'made-up', refresh_token:'made-up', expires_at: 4102444800, token_type:'bearer', user:{id:'made-up'}})); } catch (e) {}" % ref
        want_rev = None
        if apple:
            v = apple["items"]["revenue"]["y"][-1]
            want_rev = "$%.1fbn" % ((v[2] if len(v) == 4 else v[0]) / 1e9)
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            for tag, (w, h, mobile) in (("desk", (1440, 900, False)), ("phone", (390, 844, True))):
                ctx = browser.new_context(viewport={"width": w, "height": h}, user_agent=UA, is_mobile=mobile, has_touch=mobile, device_scale_factor=2 if mobile else 1)
                ctx.add_init_script(held)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))

                def look(done, tries=40):
                    seen = {}
                    for _ in range(tries):
                        page.wait_for_timeout(1000)
                        try:
                            seen = page.evaluate(LOOK)
                        except Exception:  # noqa: BLE001
                            seen = {}
                        if done(seen):
                            break
                    return seen

                def shot(name, sel):
                    try:
                        page.evaluate("s => s ? document.querySelector(s).scrollIntoView({block:'start'}) : window.scrollTo(0, 0)", sel)
                        page.wait_for_timeout(350)
                        shots[name] = page.screenshot(type="jpeg", quality=68)
                    except Exception as exc:  # noqa: BLE001
                        r.log("screenshot %s not taken (%s)" % (name, type(exc).__name__))

                page.goto("%s/fundamentals-history.html?t=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=60000)     # ?t=<milliseconds> on purpose: a cache-buster is not a company
                seen = look(lambda s: (s.get("tiles") and (s.get("index") or {}).get("rows")) or "No history" in str(s.get("status")))
                r.log("%s: status %s" % (tag, clean(seen.get("status"))[:260]))
                check(seen.get("ticker") == "AAPL" and len(seen.get("tiles") or []) >= 7 and want_rev and want_rev in " ".join(seen.get("tiles") or []),
                      "%s: Apple opens by default and the tiles read its document (revenue %s): %s" % (tag, want_rev, (seen.get("tiles") or [])[:8]))
                charts = seen.get("charts") or []
                check(len(charts) >= 7 and all(c["bars"] + c["lines"] >= 1 for c in charts) and all(c["past"] <= 0 for c in charts),
                      "%s: %d charts drawn, every end figure inside its drawing: %s" % (tag, len(charts), [(c["id"], c["box"], c["bars"], c["lines"], c["ends"][:2], c["past"]) for c in charts]))
                st = seen.get("stmt") or {}
                check(st.get("rows", 0) >= 10 and st.get("cols", 0) >= 15 and st.get("re", 0) >= 1, "%s: the income statement: %s lines x %s years to %s; %s figures marked as changed later; %s" % (
                    tag, st.get("rows"), (st.get("cols") or 1) - 1, st.get("last"), st.get("re"), st.get("count")))
                ch, tg, ix = seen.get("changes") or {}, seen.get("tags") or {}, seen.get("index") or {}
                check(ch.get("rows", 0) >= 5 and tg.get("splits") == 2, "%s: what was changed: %s rows (%s); splits told %s, tag rows %s" % (tag, ch.get("rows"), ch.get("count"), tg.get("splits"), tg.get("rows")))
                check(ix.get("rows") == 40 and len(ix.get("tiles") or []) == 4, "%s: every company: %s; tiles %s; first row %s" % (tag, ix.get("count"), ix.get("tiles"), ix.get("first")))
                check(seen.get("links") == ["https://www.sec.gov/edgar"] and seen.get("sources", 0) >= 6, "%s: the SEC is credited and nothing else linked: %s; score rows %s" % (tag, seen.get("links"), seen.get("score")))
                check((seen.get("wide") or 0) <= 1, "%s: nothing is wider than the screen (%s px over)" % (tag, seen.get("wide")))
                if tag == "desk":
                    shot("1-fundamentals-top", None)
                    shot("2-fundamentals-charts", "#s-long")
                    shot("3-fundamentals-statements", "#s-statements")
                    try:
                        page.evaluate("() => document.querySelector('svg[data-fh-chart=\"eps\"]').scrollIntoView({block:'center'})")
                        page.wait_for_timeout(300)
                        box = page.query_selector('svg[data-fh-chart="eps"]').bounding_box()
                        page.mouse.move(box["x"] + box["width"] * 0.35, box["y"] + box["height"] * 0.5)
                        page.wait_for_timeout(300)
                        tip = page.evaluate("() => document.querySelector('[data-fh-tip=\"eps\"]').innerText.replace(/\\n+/g, ' ')")
                        check("first filed" in tip and "today's shares" in tip, "desk: the hover line of an old year says what was first filed and what it is on today's shares: %s" % tip[:330])
                    except Exception as exc:  # noqa: BLE001
                        check(False, "desk: the hover line could not be read (%s)" % type(exc).__name__)
                    page.click('[data-fh-axis="q"]')
                    page.click('[data-fh-basis="first"]')
                    q = look(lambda s: "quarters" in str((s.get("stmt") or {}).get("count")), 8)
                    qc = {c["id"]: c for c in q.get("charts") or []}
                    check((qc.get("revenue") or {}).get("bars", 0) >= 40 and (qc.get("revenue") or {}).get("worked", 0) >= 1 and "as first filed" in str((q.get("stmt") or {}).get("count")),
                          "desk: quarters, as first filed: revenue %s bars (%s worked out, drawn lighter); statement %s, %s cells marked worked out" % (
                              (qc.get("revenue") or {}).get("bars"), (qc.get("revenue") or {}).get("worked"), (q.get("stmt") or {}).get("count"), (q.get("stmt") or {}).get("wo")))
                    shot("4-fundamentals-quarters-first-filed", "#s-long")
                    page.click('[data-fh-statement="cash_flow"]')
                    page.wait_for_timeout(400)
                    shot("5-fundamentals-cash-flow-quarters", "#s-statements")
                    page.fill("#fh-filter", "JPM")
                    page.wait_for_timeout(500)
                    page.click('#fh-index [data-fh-open="JPM"]')
                    j = look(lambda s: s.get("ticker") == "JPM", 20)
                    check(j.get("ticker") == "JPM" and "JPM" in str(j.get("title")) and len(j.get("charts") or []) >= 5 and "ticker=JPM" in page.url,
                          "desk: a company opens from the list: %s; %s charts (a bank files no capital spending: no free cash flow chart); address ends %s" % (
                              clean(j.get("status"))[:120], len(j.get("charts") or []), page.url.split("/")[-1][:40]))
                    shot("6-fundamentals-a-bank", None)
                    page.fill("#fh-ticker", "zzzz")
                    page.press("#fh-ticker", "Enter")
                    z = look(lambda s: "No history" in str(s.get("status")), 15)
                    check("No history is held for ZZZZ" in str(z.get("status")) and not z.get("charts") and (z.get("index") or {}).get("rows", 0) >= 1,
                          "desk: an unknown ticker is answered plainly and the list of companies stays: %s" % clean(z.get("status"))[:160])
                else:
                    shot("7-fundamentals-phone-top", None)
                    shot("8-fundamentals-phone-charts", "#s-long")
                    shot("9-fundamentals-phone-statements", "#s-statements")
                check(not errs, "%s: no script error%s" % (tag, (": " + "; ".join(errs[:3])) if errs else ""))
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
            r.ok("the engine has run on its own schedule and the page is proven in a browser")
        r.kv(status="RED" if fails else "WAITING" if waiting else "GREEN", failures=len(fails), waiting=len(waiting))
        if fails:
            sys.exit(1)


if __name__ == "__main__":
    main()
