#!/usr/bin/env python3
"""ops 16704 - quarter-ends and options expiries proven live (Khalid Dec 24 00:10 UTC): the page at desktop and phone width with
every chart drawn, the buttons, the icon under GO, the commands, and the timing line on five pages. Prints no
keys. Pictures go in the report (SHOT blocks)."""
from pathlib import Path
import base64
import importlib.util
import json
import re
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
NAME, BASE = "ops_16704_flow_dates_proof", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE_JS = """() => { try { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = s => ((q(s) || {}).textContent || '').slice(0, 600);
  const svg = ['gauge','line','map','scat','gaps','path','plans','hedge','fund'].map(k => [k, n('#fd-' + k + ' *')]);
  return {ready: document.documentElement.getAttribute('data-fd-ready'), err: String(window.__fdErr || ''), status: t('#fd-status'), now: t('#fd-now'), tiles: t('#fd-tiles'), svg: svg, events: n('#fd-events tr'), exp: t('#fd-exp'), tests: n('#fd-tests tbody tr'), years: n('#fd-gaps tbody tr'), who: n('#fd-who *'), hedge: t('#fd-hedge-note'), fund: t('#fd-fund-note'),
    bad: (document.body.innerText.match(/undefined|NaN|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    import door_browser as D
    fails, shots = [], {}

    def text(url):
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as x:
            return x.read().decode("utf-8", "replace")
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        if True:                                                    # the engine's newest code first, one run, no signal
            import boto3
            import gzip
            from botocore.config import Config
            import _lambda_deploy_helpers as H
            fn, bucket = "justhodl-flow-dates", "justhodl-dashboard-live"
            lam, s3 = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, retries={"max_attempts": 0})), boto3.client("s3", region_name="us-east-1")
            lam.update_function_code(FunctionName=fn, ZipFile=H.build_zip(ROOT / "aws/lambdas" / fn / "source"))
            lam.get_waiter("function_updated_v2").wait(FunctionName=fn, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
            a = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b'{"no_signal": true}')
            out = a["Payload"].read().decode()
            check(not a.get("FunctionError"), "engine ran: %s" % out[:200])
            b = s3.get_object(Bucket=bucket, Key="data/flow-dates.json")["Body"].read()
            d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
            check((d["collar"]["now"] or {}).get("low_put") == 6110 and d["version"] == "1.0.3", "hedge now: %s" % d["collar"]["now"])
            for o in s3.list_objects_v2(Bucket=bucket, Prefix="data/flow-dates/_dev/").get("Contents") or []:   # ops 16700's own scratch copies
                if o["Size"] > 2:
                    s3.put_object(Bucket=bucket, Key=o["Key"], Body=b"{}", ContentType="application/json")
                    r.log("emptied %s" % o["Key"])
        def got(name):
            """what the site hands out for one file beside the repository's copy"""
            try:
                q = urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"})
                with urllib.request.urlopen(q, timeout=60) as x:
                    t, h = x.read().decode("utf-8", "replace"), {k.lower(): v for k, v in x.headers.items()}
                mine = (ROOT / name).read_text(encoding="utf-8")
                r.log("%s: site %d letters, repository %d, same %s, icon %s, %s" % (name, len(t), len(mine), t == mine, "t-curves" in t, {k: h.get(k) for k in ("cf-cache-status", "age", "last-modified", "cache-control", "x-cache")}))
                return t
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (name, repr(ex)[:200]))
                return ""
        for _ in range(20):
            if "level where the hedge starts" in got("jh-flow-dates.js"):
                break
            time.sleep(15)
        check("data-fd-ready" in got("jh-flow-dates.js"), "justhodl.ai serves the page's script")
        icon = check("t-qend" in got("jh-tool-cats.js"), "justhodl.ai serves the new icon")
        A = load("ops_6846")
        def late(_s, _f):
            raise TimeoutError("ten minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(600)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)
                r.log("browser up at %d s" % (time.time() - T0))

                def open_page(vp, path, ready, scale=1, tries=45):
                    ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=scale)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(tries):
                        try:                                       # the site's menu reloads a brand-new browser once
                            page.wait_for_timeout(1000)
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs
                R = "() => document.documentElement.getAttribute('data-fd-ready') === '1'"
                for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                    ctx, page, errs = open_page(vp, "/flow-dates.html?n=%d" % time.time(), R, 2 if label == "phone" else 1)
                    page.wait_for_timeout(1500)
                    x = page.evaluate(STATE_JS)
                    r.log("%s at %d s: %s" % (label, time.time() - T0, json.dumps(x)[:3600]))

                    def shot(n):
                        page.wait_for_timeout(500)
                        shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=62 if label == "desktop" else 45)
                    check(x.get("ready") == "1" and not x.get("err") and not x.get("bad"), "%s: page ready, no broken words" % label)
                    check(all(k[1] > 5 for k in x.get("svg") or [["none", 0]]), "%s: every chart drawn %s" % (label, x.get("svg")))
                    check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                    for s in ("now", "ahead", "who", "opt", "pattern", "tests", "plans", "hedge", "fund", "method"):
                        page.evaluate("s => document.getElementById('s-' + s).scrollIntoView()", s)
                        shot(s)
                    k = page.evaluate("async () => { let n = 0; for (const id of ['fd-kind', 'fd-mkt', 'fd-map-d', 'fd-gapv', 'fd-testf', 'fd-pathk', 'fd-planv']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 60)); } return n; }")
                    y = page.evaluate(STATE_JS)
                    check(k > 15 and not y.get("bad") and all(q[1] > 5 for q in y["svg"]), "%s: %d buttons pressed, charts still drawn, tests listed %s" % (label, k, y.get("tests")))
                    check(not errs, "%s: no script error %s" % (label, errs[:3]))
                    ctx.close()
                for pg in ("best-trades", "buy-check", "risk-reward", "dealer-gamma", "systematic-flows", "start-of-day", "opex-calendar", "rebalance-radar"):
                    sel = {"start-of-day": "#sd-flow"}.get(pg, ".jh-flow-line") if pg not in ("opex-calendar", "rebalance-radar") else "a[href='/flow-dates.html']"
                    ctx, page, errs = open_page({"width": 1440, "height": 900}, "/%s.html?n=%d" % (pg, time.time()), "() => !!document.querySelector(\"%s\")" % sel, 1, 25)
                    t = page.evaluate("s => (document.querySelector(s) || {}).textContent || ''", sel)
                    check(len(t) > 10, "%s: %s" % (pg, t[:260]))
                    if pg in ("best-trades", "opex-calendar"):
                        shots[pg] = page.screenshot(type="jpeg", quality=55)
                    ctx.close()
                if icon:
                    ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 1, 30)
                    tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                    check(any("Quarter-end" in t for t in tiles[:6]), "side menu icons: %s" % tiles[:7])
                    page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                    page.wait_for_timeout(1500)
                    shots["icon"] = page.screenshot(type="jpeg", quality=60)
                    ctx.close()
                    go = text("%s/jh-chart-bbgo.js?n=%d" % (BASE, time.time()))
                    check(all('id: "%s"' % i in go for i in ("QEND", "OPEX", "MEND", "PENS", "JPMC")), "GO commands QEND, OPEX, MEND, PENS, JPMC are live")
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s after %s: %s" % (time.time() - T0, list(shots)[-1:], repr(ex)[:300]))
        signal.alarm(0)
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            r.lines += [b64[i:i + 3000] for i in range(0, len(b64), 3000)]
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
