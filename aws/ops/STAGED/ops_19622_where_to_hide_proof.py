#!/usr/bin/env python3
"""ops 19622 - Where to hide proven live (Khalid, Dec 30 17:17 UTC): the figures of twelve known funds worked out a second time from another
source (FMP's closes in asset-returns-bank against the Sharadar closes the engine uses), then the page at 1440, 390 and 360 pixels through the
sign-in door: every part drawn, every chip pressed, a name looked up, the icon under GO and the GO commands.  Writes nothing.  The pictures name
stocks from the licensed bank, so they come out sealed for the session that asked (ops_19622_sealed.md)."""
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import signal
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared", "aws/lambdas/justhodl-where-to-hide/source"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19622_where_to_hide_proof", "https://justhodl.ai", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUSm2AYVFBqoThHwb1Bf4g2yptkJswDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1yZXBvcnQwHhcNMjYxMjMwMTc0MzI3
WhcNMjcwMjI4MTc0MzI3WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXJlcG9ydDCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBAL1p0yv52xzTE+s7Gd8VMS+4
REsPt2MPKlbeBMsE73xy3rcgu2CrOKLXKKe5bXvddZNP49AyQhXwlfJLDGujxu/u
fQsk4k+dE4n/5TJ5NDXzJ38Jq4knv3dDBIh6l0Z4aSZjZIs16Q/YM98iFhHRd8gx
mr5XJRqU8VkS+rmUnin1fkf3VU7tHXiPxt4isTu6+cLFkgXWQlhMTj/pGLowJHyB
MmJrmul+IMRr+U3VDnXMR74mqhnEfYvPJ6UDgr0mySP5YPTcTTkUeDGLRRL8kBM8
dtQacWH4Iy8dVCr9eHtB7N+V9g7JnFnTHGqFYLjbJQ6q7HvyEbYlugDDJBZXcMYb
SoexYglPDISCcQd0WidJ5nmx/ATdiOVPSAz9KLRBX3of88FBYDl0Pu6pqxr+t19j
53Hg8WbsPN+KQ0yCBB34kEDtF2QWQn3rC/2u9+ZTK40jhfEPBNrE0ROhaQrDMJvv
jLUpwtdWmfpGVUUglwQYvfEGeObMnU+9MeugKLc1XwIDAQABo1MwUTAdBgNVHQ4E
FgQUzerDFkbO+nowkr+Ltm2dkVhXf1cwHwYDVR0jBBgwFoAUzerDFkbO+nowkr+L
tm2dkVhXf1cwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAAXeV
hlA+6cPdHww75+BYT/oQ2d6BhWF31qWyxeNlcIc/lJPJuuEv1BiLu+cctbuP6oHM
jl6mv4z5TDP71MB7xHqb61tO7tGDKgI7amxBYTiu1ZBEWoXgtApGREFhWkliGf0o
jzLwcDNftL1qylMVJASJ+YQvNyGkfxBXav2oVEhVdG59R44+vt4OFqa0/dCpotta
uafpxagvn1kG0qVdd8GWJpV2e/RgUPXC2uQW3/9ksbOHrXEvrB7rrUZ1dBYGmZyh
yu4g9LKg2UYY0YIQInKKMvpDe+r0cCgURK1Lo1lZnTpfh19t175xvEVcY5TFkd5l
S5UfHEAEWOBnwKpwX92YWKDZVbVNg4AYJTChUcNj7h9Gwp0poRfIIdn6HEdc6NI+
LMVeAWI4/e8cfI4TpV3G3v/yP24pV59fqt/kx5b4CoMw+5KhCY9MHs2UvXlySn0W
Y2jUJP6eORLsGY+oUo9MZh65bE3O2nU+hJP0Y+DHrtqwE462OyPTKN5hA5Ii
-----END CERTIFICATE-----
"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).textContent || '').slice(0, 400);
  return {ready: document.documentElement.getAttribute('data-wh-ready'), status: t('#wh-status'), read: t('#wh-read'), classes: n('#wh-assets tbody tr'), cells: n('#wh-assets td.h'), funds: n('#wh-funds tbody tr'), stocks: n('#wh-stocks tbody tr'), dots: n('#wh-dots circle'),
    pairs: n('#wh-gb .wh-row'), test: n('#wh-test .wh-row'), cost: n('#wh-cost path'), calm: n('#wh-calm path'), best: n('#wh-p-stock tbody tr'), broke: n('#wh-broke tbody tr'), young: n('#wh-young tbody tr'), cellw: (document.querySelector('td.h i') || {}).offsetWidth, rowh: (document.querySelector('.wh-row') || {}).offsetHeight,
    bad: (document.body.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    import door_browser as D
    import wh_core as C
    fails, shots, s3 = [], {}, boto3.client("s3", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        doc, every = get("data/where-to-hide.json"), get("data/where-to-hide/all.json")
        r.log("document %s, engine %s, closes to %s, counts %s" % (doc["built"], doc["version"], doc["as_of"], doc["counts"]))
        r.log("missing asset classes: %s" % [x["n"] for x in doc["assets"] if x.get("gone")])
        c = {k: i for i, k in enumerate(every["cols"])}
        by, cs = {x[0]: x for x in every["rows"]}, [x for x in doc["crises"] if x["id"] in every["crises"]]
        far, n = [], 0
        for t in ("SPY", "TLT", "IEF", "SHY", "GLD", "XLP", "XLU", "XLV", "LQD", "HYG", "AGG", "VNQ", "EEM", "IWM"):
            if t == "XLU":      # that source counts the payouts before a split twice (ops 19624)
                continue
            rows = [x for x in get("asset-returns-bank/%s.json.gz" % t)["rows"] if x[0] <= doc["as_of"]]
            again = C.table([x[0] for x in rows], [x[1] for x in rows], cs)
            for a, b, q in zip(again, by[t][c["cr"]], cs):
                if a and b:
                    n += 2
                    far += [(t, q["id"], a, b)] if abs(a[0] - b[0]) > .6 or abs(a[1] - b[1]) > .6 else []
        check(n > 250 and len(far) <= n * .02, "13 known funds worked out again from another source: %d of %d figures differ by more than 0.6 points %s" % (len(far), n, far[:6]))

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        mine = (ROOT / "jh-where-to-hide.js").read_text(encoding="utf-8").split("*/", 1)[1][:4000]
        live = False
        for _ in range(24):
            try:
                live = mine in text("jh-where-to-hide.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(15)
        check(live, "justhodl.ai serves this version of the page's script")
        go = text("jh-chart-bbgo.js")
        check(all('id: "%s"' % k in go for k in ("HIDE", "HIDETF", "HIDSTK", "HIDTST")), "GO commands HIDE, HIDETF, HIDSTK and HIDTST are live")
        check("t-hide" in text("jh-tool-cats.js"), "the icon's file is live")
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

                def shot(page, k, sel=None):
                    page.wait_for_timeout(400)
                    shots[k] = base64.b64encode((page.locator(sel) if sel else page).screenshot(type="jpeg", quality=55)).decode()
                have = len([x for x in doc["assets"] if not x.get("gone")])
                for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844), ("small", 360, 740)):
                    ctx, page, errs = open_page({"width": w, "height": h}, "/where-to-hide.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-wh-ready') === '1'")
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps(z)[:1500]))
                    check(z["ready"] == "1" and not z["bad"] and not errs, "%s: page ready, no script error, no broken words %s" % (label, errs[:2]))
                    check(z["classes"] == have and z["cells"] == have * len(doc["crises"]) and z["funds"] >= 15 and z["stocks"] == 16 and z["dots"] >= 40 and z["pairs"] >= 20 and z["test"] >= 12 and z["cost"] == 3 and z["calm"] == 3 and z["best"] == 11 and z["broke"] == 7, "%s: every part drawn" % label)
                    check(z["wide"] <= 0 and z["cellw"] >= 40 and z["rowh"] <= 120, "%s: nothing off the side, cells %s px wide, rows %s px high" % (label, z["cellw"], z["rowh"]))
                    if label != "small":
                        page.evaluate("() => { const h = document.querySelector('header'); if (h) h.style.position = 'static'; }")
                        for s in ("today", "assets", "price", "etfs", "stocks", "test", "cost", "calm", "past", "young", "method"):
                            shot(page, "%s-%s" % (label, s), "#s-" + s)
                    k = page.evaluate("async () => { let n = 0; for (const id of ['wh-a-mode','wh-f-kind','wh-s-sec','wh-t-group','wh-t-rule','wh-c-group','wh-c-mode','wh-v-mode','wh-p-crisis']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 40)); } return n; }")
                    page.fill("#wh-q", "KO")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    found = page.evaluate("() => ((document.querySelector('#wh-found tbody tr:nth-child(2) th') || {}).textContent || '')")
                    check(k >= 50 and not y["bad"] and not errs and found.startswith("KO"), "%s: %d chips pressed without a fault, KO looked up" % (label, k))
                    shot(page, "%s-find" % label, "#s-find")
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                check(any("Where to hide" in t for t in tiles), "side menu icons: %s" % tiles[:16])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1500)
                shot(page, "icon")
                ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('HIDSTK')", 30)
                check(page.evaluate("() => document.body.innerHTML.includes('HIDSTK')"), "the GO page shows the HIDE commands")
                ctx.close()
                browser.close()
        except Exception as ex:  # noqa: BLE001
            check(False, "stopped at %d s: %s" % (time.time() - T0, repr(ex)[:300]))
        signal.alarm(0)
        pack = {"docs": {"data/where-to-hide.json": doc, "data/where-to-hide/all.json": every, "data/where-to-hide/record.json": get("data/where-to-hide/record.json")}, "shots": shots}
        (ROOT / "aws/ops/reports/latest/ops_19622_sealed.md").write_text(seal(base64.b64encode(gzip.compress(json.dumps(pack).encode())).decode(), CERT))
        r.kv(problems=len(fails), shots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
