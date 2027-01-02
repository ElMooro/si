#!/usr/bin/env python3
"""ops 19702 - Market cycle proven live (Khalid, Dec 30 17:17 UTC): the page at 1440, 390 and 360 pixels through the sign-in door with every
part drawn, the chips, another market opened, the icon under GO and the GO commands; and the page's numbers worked out a second time, by
another route, from the closes the engine keeps. Writes nothing. Pictures stay with the run that asked for them (MC_SHOTS), never here."""
from pathlib import Path
import gzip
import importlib.util
import json
import math
import os
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19702_market_cycle_proof", "https://justhodl.ai", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
OUT = os.environ.get("MC_SHOTS")
T0 = time.time()
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).textContent || '').slice(0, 700);
  return {ready: document.documentElement.getAttribute('data-mc-ready'), one: document.documentElement.getAttribute('data-mc-one'), err: String(window.__mcErr || ''), status: t('#mc-status'), now: t('#mc-now'),
    svg: ['ahead','map','share','price','yoy','lens','age','cal','said'].map(k => [k, n('#mc-' + k + ' *')]), rows: n('#mc-board tbody tr'), cycles: n('#mc-cycles tbody tr'), turns: n('#mc-turns tbody tr'), maybe: n('#mc-maybe tbody tr'), near: n('#mc-near tbody tr'), follow: n('#mc-follow tbody tr'),
    bad: (document.body.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def turns_again(rows, fall):
    """the turns by another route: walk back from every line-crossing to the extreme before it"""
    v, out, i, side, start = [x for _, x in rows], [], 0, None, 0
    while i < len(v):
        seg = v[start:i + 1]
        hi, lo = max(seg), min(seg)
        if side != "bear" and v[i] <= hi * (1 - fall) * (1 + 1e-12):
            start, side = start + seg.index(hi), "bear"
            out.append((rows[start][0], 0, rows[i][0]))
        elif side != "bull" and v[i] >= lo / (1 - fall) * (1 - 1e-12):
            start, side = start + seg.index(lo), "bull"
            out.append((rows[start][0], 1, rows[i][0]))
        i += 1
    return out


def main():
    from ops_report import report
    import boto3
    import door_browser as D
    fails, s3 = [], boto3.client("s3", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        doc = get("data/market-cycle.json")
        r.log("document %s, closes to %s, %d markets, notes %s, missing %s, old %s" % (doc["generated_at"], doc["as_of"], len(doc["rows"]), doc["notes"], doc["missing"], doc["old"]))
        by = {x["id"]: x for x in doc["rows"]}
        # the S&P 500 and the Nasdaq from the engine's own bank, dated a second time by the slow and plain route
        for mid, since in (("NASDAQ", "1995-01-01"), ("SPX", "1990-01-01"), ("DE", "2005-01-01")):
            rows = [x for x in get("market-cycle-bank/v1/live-%s.json.gz" % mid)["rows"] if x[0] >= since and x[0] <= by[mid]["asof"]]
            again = turns_again(rows, by[mid]["fall"] / 100)
            mine = [(p[0], p[1], p[4]) for p in by[mid]["ph"]]
            last = again[-1]
            check(last in mine and all(x in mine for x in again[2:]), "%s: %d turns since %s dated a second time, all on the page; the last one %s" % (mid, len(again) - 2, since[:4], last))
            check(abs(rows[-1][1] / by[mid]["px"] - 1) < 1e-4 and abs(rows[-1][1] / by[mid]["since_px"] - 1 - by[mid]["gain"] / 100) < 1e-3, "%s: last close and gain agree with the bank" % mid)
        x = by["SPX"]
        p0, m = x["in"] / 100, x["mean"]
        mid = max(0.0, -m * math.log(1 - (.5 - p0) / (1 - p0))) if p0 < .5 else 0
        check(abs(mid - x["q"][2]) <= .012 * m, "S&P 500: middle of the time left worked out again: %d days, the page %d" % (mid, x["q"][2]))

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        mine = (ROOT / "jh-market-cycle.js").read_text(encoding="utf-8").split("*/", 1)[1][:4000]
        for _ in range(24):
            try:
                live = mine in text("jh-market-cycle.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(15)
        check(live, "justhodl.ai serves this version of the page's script")
        go = text("jh-chart-bbgo.js")
        check('id: "MCYC"' in go and 'id: "MCTP"' in go, "GO commands MCYC and MCTP are live")
        check("t-cycle" in text("jh-tool-cats.js"), "the icon's file is live")
        A = load("ops_6846")

        def late(_s, _f):
            raise TimeoutError("ten minutes are over")
        signal.signal(signal.SIGALRM, late)
        signal.alarm(600)
        try:
            with A.ensure_playwright(r.log)() as p:
                browser = A.launch(p, r.log)

                def open_page(vp, path, ready, tries=45):
                    ctx = browser.new_context(viewport=vp, user_agent=UA)
                    ctx.add_cookies([D.cookie()])
                    ctx.route("**/*", D.as_the_app())
                    page, errs = ctx.new_page(), []
                    page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                    page.goto("%s%s" % (BASE, path), wait_until="domcontentloaded", timeout=90000)
                    for _ in range(tries):
                        try:
                            page.wait_for_timeout(1000)
                            if page.evaluate(ready):
                                break
                        except Exception:  # noqa: BLE001
                            pass
                    return ctx, page, errs

                def shot(page, n):
                    if OUT:
                        page.wait_for_timeout(500)
                        page.screenshot(path="%s/%s.jpg" % (OUT, n), type="jpeg", quality=60)
                R = "() => document.documentElement.getAttribute('data-mc-one') === 'SPX'"
                for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844), ("small", 360, 740)):
                    ctx, page, errs = open_page({"width": w, "height": h}, "/market-cycle.html?n=%d" % time.time(), R)
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps({k: v for k, v in z.items() if k != "now"})[:1500]))
                    check(z["ready"] == "1" and not z["err"] and not z["bad"] and not errs, "%s: page ready, no script error, no broken words %s" % (label, errs[:2]))
                    check(all(k[1] > 20 for k in z["svg"]) and z["rows"] == len(doc["rows"]) and z["cycles"] == len(x["ph"]), "%s: every chart drawn, %d markets, %d S&P 500 cycles" % (label, z["rows"], z["cycles"]))
                    check(z["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, z["wide"]))
                    check("{:,}".format(x["age"]) + " days" in z["now"] and (x["q"][2] < 15 or "{:,}".format(x["q"][2]) + " days" in z["now"]), "%s: the first lines say the document's age and days left" % label)
                    for s in ("now", "board", "map", "one", "turns", "test", "follow", "method"):
                        page.evaluate("(function(){document.getElementById('s-%s').scrollIntoView()})()" % s)
                        shot(page, "%s-%s" % (label, s))
                    k = page.evaluate("async () => { let n = 0; for (const id of ['mc-grp','mc-ord','mc-mapr','mc-sharev','mc-oner','mc-turnf','mc-agek','mc-followp']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 50)); } document.querySelectorAll('#mc-grp button')[0].click(); document.querySelector('#mc-board [data-id=GOLD] th').click(); return n; }")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    check(k >= 30 and y["one"] == "GOLD" and not y["err"] and not y["bad"] and y["cycles"] == len(by["GOLD"]["ph"]), "%s: %d chips pressed, gold opened with its %d cycles" % (label, k, y["cycles"]))
                    shot(page, "%s-gold" % label)
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                check(any("Market cycle" in t for t in tiles), "side menu icons: %s" % tiles[:14])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1500)
                shot(page, "icon")
                ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerText.includes('MCYC') || document.body.innerText.length > 4000", 30)
                page.wait_for_timeout(1500)
                check(page.evaluate("() => document.body.innerHTML.includes('MCYC')"), "the GO page shows the MCYC card")
                shot(page, "go")
                ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s: %s" % (time.time() - T0, repr(ex)[:300]))
        signal.alarm(0)
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
