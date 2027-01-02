#!/usr/bin/env python3
"""ops 20120 - Fallen giants proven live (Khalid, Jan 1 2027 20:42 UTC): first run if the document isn't there, every company's 250-week
average and fall worked out a second time from the system's own weekly closes, then the page at 1440 and 390 pixels through the sign-in
door: every part drawn, sorted by many figures, filters and one company pressed, the icon and the GO codes. Writes nothing but that first
run. Pictures stay with the run that asked for them (FG_SHOTS). Argument "numbers" stops before the browser."""
from pathlib import Path
import importlib.util
import json
import os
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET, FN = "ops_20120_fallen_giants_proof", "https://justhodl.ai", "justhodl-dashboard-live", "justhodl-fallen-giants"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
OUT = os.environ.get("FG_SHOTS")
STATE = """() => { const n = s => document.querySelectorAll(s).length, b = document.body, rows = [...document.querySelectorAll('#fg-table tbody tr')], a = (s, k) => { const e = document.querySelector(s); return e && e.getAttribute(k); };
  return {ready: b.getAttribute('data-fg-ready'), err: b.getAttribute('data-fg-error'), sort: b.getAttribute('data-fg-sort'), order: rows.slice(0, 41).map(r => r.getAttribute('data-t')), rows: rows.length, falls: +a('[data-falls]', 'data-falls'), news: n('[data-news]'), near: n('[data-near]'), one: a('#fg-one', 'data-one'),
    from: a('#fg-line [data-line]', 'data-first'), to: a('#fg-line [data-line]', 'data-last'), since: a('#fg-breadth [data-line]', 'data-first'), until: a('#fg-breadth [data-line]', 'data-last'), test: n('#fg-signals tbody tr'), back: n('#fg-recovery tbody tr'), traits: n('#fg-traits tbody tr'), say: document.querySelector('#fg-say').textContent.slice(0, 200),
    status: document.querySelector('#fg-status').textContent, bad: (b.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    import door_browser as D
    import jh_pass
    fails, s3 = [], boto3.client("s3", region_name="us-east-1")

    def web(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache", **jh_pass.headers(url)}), timeout=60) as z:
            return z.read().decode("utf-8", "replace")

    def js(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            import gzip
            b = gzip.decompress(b)
        return json.loads(b)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        try:
            doc = js("data/fallen-giants.json")
        except Exception:  # noqa: BLE001
            doc = None
        if not doc or not doc.get("tail"):                                        # the first run, and once more when the long test came after it
            lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=880, retries={"max_attempts": 0}))
            z = lam.invoke(FunctionName=FN, Payload=b"{}")
            body = z["Payload"].read().decode()
            check(not z.get("FunctionError"), "the engine ran: %s" % body[:900])
            doc = js("data/fallen-giants.json")
        at = {k: i for i, k in enumerate(doc["cols"])}
        by = {x[0]: x for x in doc["rows"]}
        r.log("document %s, closes %s, %s, second source %s, %s s" % (doc["generated_at"], doc["as_of"], json.dumps(doc["counts"]), json.dumps(doc["check"]), doc["seconds"]))
        check(doc["check"]["agree"] >= .98 * doc["check"]["second_source"] and doc["check"]["second_source"] > 450, "last closes agree with the second source")
        w = js("data/screen/bars/sp-w.json")
        got = []
        for t, b in w["bars"].items():                                            # [first day number, decimals, close steps ...]
            x = by.get(t.replace(".", "-"))
            if not x or x[at["ma"]] is None:
                continue
            c, s = [], 0
            for v in b[2]:
                s += v
                c.append(s / 10 ** b[1])
            if len(c) >= 250:
                got.append((abs(sum(c[-250:]) / 250 / x[at["ma"]] - 1), t))
        got.sort()
        r.log("250-week average against the system's own weekly closes: %d companies, middle gap %.4f, furthest %s" % (len(got), got[len(got) // 2][0] if got else -1, got[-8:]))
        check(len(got) > 400 and sum(1 for g, _ in got if g < .02) > .9 * len(got), "the 250-week average agrees within 2%% for %d of %d" % (sum(1 for g, _ in got if g < .02), len(got)))
        rec = js("data/fallen-giants/record.json")
        check({c["id"] for c in rec["crises"]} == {"1998", "2008", "2019"} and len(rec["signals"]) >= 19 and rec["gone"] > 400, "the long test holds the three crises and %d companies that left the index" % rec["gone"])
        if "numbers" in sys.argv:
            return sys.exit(1 if fails else 0)
        mine = (ROOT / "jh-fallen-giants.js").read_text(encoding="utf-8")[-5000:]
        for _ in range(12):
            try:
                live = mine in web("%s/jh-fallen-giants.js?n=%d" % (BASE, time.time()))
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(10)
        check(live, "justhodl.ai serves this version of the page's script")
        go = web("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
        check(all('id: "%s"' % x in go for x in ("FALLEN", "FALLSQ", "FALLDB", "FALLMA", "FALLTST")) and "t-fallen" in web("%s/jh-tool-cats.js?n=%d" % (BASE, time.time())), "the GO codes and the icon are live")
        A = load("ops_6846")

        def late(_s, _f):
            raise TimeoutError("time is over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(480)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def open_page(vp, path, ready):
                    ctx = browser.new_context(viewport=vp, user_agent=UA)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(40):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs

                def shot(page, n, full=False):
                    if OUT:
                        page.wait_for_timeout(400)
                        page.screenshot(path="%s/%s.png" % (OUT, n), full_page=full)
                for label, w_, h in (("desktop", 1440, 900), ("phone", 390, 844)):
                    ctx, page, errs = open_page({"width": w_, "height": h}, "/fallen-giants.html?n=%d" % time.time(), "() => document.body.getAttribute('data-fg-ready') && !!document.querySelector('#fg-line [data-line]')")
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(z)))
                    check(z["ready"] == doc["as_of"] and not z["err"] and not z["bad"] and not errs, "%s: ready, no script error, no broken words %s" % (label, errs[:2]))
                    check(z["order"][0] == "S&P 500" and z["rows"] == 41 and z["falls"] == 21 and z["news"] == 5 and z["near"] == 1 and z["test"] >= 20 and z["back"] == 4 and z["traits"] >= 9 and z["since"] < "1998-12" and z["until"] >= doc["week"], "%s: every part drawn, the S&P 500 first" % label)
                    check(z["wide"] <= 0, "%s: nothing off the side" % label)
                    shot(page, label)
                    shot(page, label + "-whole", True)
                    sorted_ = 0
                    for g, k in (("val", "ps"), ("val", "peg"), ("grow", "ord"), ("grow", "sq_y"), ("fall", "up_low"), ("qual", "roic"), ("main", "cap"), ("sig", "ma_gap")):
                        page.click("#fg-groups [data-k=%s]" % g)
                        page.evaluate("k => document.querySelector('#fg-table th[data-k=\"' + k + '\"]').click()", k)
                        y = page.evaluate(STATE)
                        v = [by[t][at[k]] for t in y["order"][1:]]
                        v = [x for x in v if x is not None]
                        up = y["sort"].endswith(":low")
                        good = y["order"][0] == "S&P 500" and y["sort"].startswith(k + ":") and len(v) > 20 and v == sorted(v, reverse=not up) and not y["bad"]
                        sorted_ += good
                        if not good:
                            r.log("%s: %s %s %s" % (label, k, y["sort"], v[:8]))
                    check(sorted_ == 8, "%s: sorted by eight figures from every group, the S&P 500 staying on top (%d right)" % (label, sorted_))
                    page.click("#fg-size [data-k='0']")
                    for f, k, want in (("sq", "sq", 1), ("db1", "db", 1), ("db2", "db", 2)):
                        page.click("#fg-filter [data-k=%s]" % f)
                        y = page.evaluate(STATE)
                        n = sum(1 for x in doc["rows"][1:] if x[at[k]] == want)
                        check(y["rows"] - 1 == min(40, n) and all(by[t][at[k]] == want for t in y["order"][1:]), "%s: only %s shows its %d companies" % (label, f, n))
                    page.click("#fg-filter [data-k='']")
                    page.locator("#s-list").scroll_into_view_if_needed()
                    shot(page, label + "-table")
                    page.fill("#fg-t", "nike")
                    page.click("#fg-form button")
                    page.wait_for_timeout(2500)
                    for k in ("10:px", "3:px", "all:yoy", "all:px"):
                        page.click("#fg-range [data-k='%s']" % k)
                    y = page.evaluate(STATE)
                    check(y["one"] == "NKE" and y["from"] < "1996-01-01" and y["to"] >= doc["week"] and not y["bad"] and not errs, "%s: Nike opened by its name, %s to %s" % (label, y["from"], y["to"]))
                    page.click("#fg-range [data-k='3:px']")
                    shot(page, label + "-nike")
                    for k in ("d50", "b"):
                        page.click("#fg-bk [data-k=%s]" % k)
                    page.click("#fg-bv [data-k=yoy]")
                    for k in ("m1", "m6", "y1"):
                        page.click("#fg-hz [data-k=%s]" % k)
                    y = page.evaluate(STATE)
                    check(not y["bad"] and not errs, "%s: the count since 1998, its change on a year and the test's periods pressed" % label)
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/fallen-giants.html#only=db2", "() => document.body.getAttribute('data-fg-ready')")
                y = page.evaluate(STATE)
                check(y["rows"] > 1 and all(by[t][at["db"]] == 2 for t in y["order"][1:]), "a link to the finished double bottoms opens on them")
                browser.close()
        finally:
            signal.alarm(0)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
