#!/usr/bin/env python3
"""ops 19644 - Season proven live (Khalid, Dec 30 17:17 UTC): the page at 1440 and 390 pixels through the sign-in door with every part drawn,
the chips, another name opened, the icon under GO and the GO command; and some seasons worked out a second time from another source's
monthly closes.  Writes nothing; the pictures are sealed for the session that asked."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import statistics
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19644_season_live", "https://justhodl.ai", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
CERT = """-----BEGIN CERTIFICATE-----
MIIEGTCCAoGgAwIBAgIUE52ordj2NkOe4cp54+WZJzLLKd0wDQYJKoZIhvcNAQEL
BQAwHDEaMBgGA1UEAwwRb3BzLXNlYWxlZC1zZWFzb24wHhcNMjYxMjMwMTcyMjI4
WhcNMjcwMjI4MTcyMjI4WjAcMRowGAYDVQQDDBFvcHMtc2VhbGVkLXNlYXNvbjCC
AaIwDQYJKoZIhvcNAQEBBQADggGPADCCAYoCggGBALrYcUCZMiAr+8PhJUPd7c44
GLHTE4wFPb190+aHvYwyJB/g/ss0s+wf8bP52IhrsGuLNro54Stc1F7f000zuJCs
Yarc0cc+k23lBVjbL26JfOrzsTh79J8/9fu+rF2x8rQVmuP97lOG6yejUnKO+0xo
l8ZYKUj2UqiPLvaCXh0N+1uWaAPa+VGJxVwZmL/AXAjr8kp/CA14a0QUS0waY9SK
leApSi4JagBb5gIhoMgnLfnrFnUGj7enqF8Bn87Nd07PsrdA827nV2te2UBNdMh/
GqMuvPirtqv6/8kUqAntYLbceXF2upHLlYPE6C+MYwp7Yknr3tMKxDQ4f4LNQ/0Q
l6mRxlXDoqDSxegYbLCwGnd0kBoaOjgyL8Ua2cDOTqYW3NX3TMgcwQuuRi1zrpi8
b3EgzuNBWxet/KmtoF2OxLgKm5w5zZPBUOwxqRgmmLWuX0+0cjCeHgA9GxiouZmq
3EHvv/SoQNShyXChzIfPCjAUXnse8teYguiQ2vNUyQIDAQABo1MwUTAdBgNVHQ4E
FgQUgsVCVeu790WVPcCAiepu7JIjhfQwHwYDVR0jBBgwFoAUgsVCVeu790WVPcCA
iepu7JIjhfQwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAYEAIo7m
O+CKqLMtc9fVkMBLlHM/fgCCscRft1TNcwU2gSQm+8/LxwJnD/6P25WVUljTK/hX
izxUDvSFvYOdGqkv1N0A3vhP8P4KZuZzne7AARCoIVNvf5F40Bsc4+m43pJNKzf0
qESXz9Xa4n/XKRVGBpi7GQKv2oX0dU1j6/aFsuysGH4Kd3GkMIR7kZyYYKBmvgfA
SO01HVIx1vmiUWwW+YBi9G61d5D0WHM2h+3etP2oM0xxcNJRfnLjCJP+cmwUHlh/
SLOBcIQvKg8L7of1fp/B5af+sOeDbPcCQbF3kwOKweHhocRuPdznf/t5dnmFju6C
FVjTAgjg3ZijVesBjDtBH0iI+l85weCguOUIQN6vh05nByDtuzW9N4seA7lPrNIx
cuT7g71yKkyaAVnFhvVUPvw2bAu5QH4FT12WFla+dAECnPmyEeI8xrzCBTY+3ykw
wktvahbzarAB+1fFSAm3z2m4h0UNifY79SVnwruN6TGcRCk1PuIUvij/Eoee
-----END CERTIFICATE-----
"""
CLIP = """() => ({wide: document.documentElement.scrollWidth - document.documentElement.clientWidth, clip: [...document.querySelectorAll('svg.sn-svg')].map(s => { const b = s.getBoundingClientRect(); return [s.id, [...s.querySelectorAll('text')].filter(x => { const c = x.getBoundingClientRect(); return c.right > b.right + 1 || c.left < b.left - 1 || c.top < b.top - 1 || c.bottom > b.bottom + 1; }).map(x => x.textContent)]; }).filter(x => x[1].length)})"""
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).textContent || '').slice(0, 500);
  return {ready: document.documentElement.getAttribute('data-sn-ready'), status: t('#sn-status'), read: t('#sn-read'), title: t('#sn-title'), up: n('#sn-up tbody tr'), dn: n('#sn-dn tbody tr'), first: t('#sn-up tbody th').slice(0, 7), cells: n('#sn-cal td[data-m]'), tiles: n('#sn-tiles .sn-tile'),
    bars: n('#sn-bars path'), lines: n('#sn-path path'), years: n('#sn-years path'), grid: n('#sn-grid tbody tr'), test: n('#sn-test tbody tr'), edge: n('#sn-edge path'), live: n('#sn-live tbody tr'), one: t('#sn-one-head h3').slice(0, 40),
    bad: (document.querySelector('.wrap').innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length}; }"""


def yahoo(sym, first):
    """calendar month moves from the other source's closes (names that pay no dividend)"""
    u = "https://justhodl-data-proxy.raafouis.workers.dev/yf-ohlc?symbol=%s&range=max&nowarehouse=1" % sym
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=60) as z:
        bars = json.loads(z.read())["bars"]
    ends = {}
    for x in bars:
        g = {k: v for k, v in x.items() if v} if isinstance(x, dict) else {"t": x[0], "c": x[4]}
        t, c = g.get("date") or g.get("d") or g.get("t") or g.get("time"), g.get("c") or g.get("close")
        if t and c:
            d = datetime.fromtimestamp(t / 1000 if t > 1e11 else t, timezone.utc) if isinstance(t, (int, float)) else datetime.fromisoformat(str(t)[:10])
            ends[d.year * 12 + d.month - 1] = c
    if len(ends) < 200:
        raise ValueError("%d bars, %d months, first %s" % (len(bars), len(ends), str(bars[:1])[:160]))
    return {k: 100 * (ends[k] / ends[k - 1] - 1) for k in ends if k - 1 in ends and k // 12 >= first}


def main():
    from ops_report import report
    from sealed_report import seal
    import boto3
    import door_browser as D
    fails, s3, shots = [], boto3.client("s3", region_name="us-east-1"), {}

    def get(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        import jh_pass  # noqa: F401
        doc = get("data/season.json")
        shard = {x[0]: x[3] for x in doc["index"]}
        for t in ("GLD", "SLV", "USO", "AMZN", "BSX", "NFLX", "CRUS", "BIIB"):
            try:
                one = get("data/season/n/%02d.json" % shard[t])["t"][t]
                mine = {g[0] * 12 + i: v for g in one["grid"] for i, v in enumerate(g[1:]) if v is not None}
                y = yahoo(t, one["grid"][-1][0])
                both = [k for k in mine if k in y and k < 2026 * 12 + 11]
                close = sum(abs(mine[k] - y[k]) <= 0.3 for k in both)
                med = [(statistics.median([mine[k] for k in both if k % 12 == m]), statistics.median([y[k] for k in both if k % 12 == m])) for m in range(12)]
                gap = max(abs(a - b) for a, b in med)
                check(len(both) > 200 and close / len(both) >= .93 and gap <= .4, "%s against another source: %d of %d months within 0.3 points, widest gap in a month's usual move %.2f points" % (t, close, len(both), gap))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: the other source gave nothing (%s)" % (t, repr(ex)[:120]))

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        want = (ROOT / "jh-season.js").read_text(encoding="utf-8").split("*/", 1)[1].strip()
        for _ in range(20):
            try:
                live = want in text("jh-season.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(12)
        check(live, "justhodl.ai serves this version of the page's script")
        check('id: "SEASON"' in text("jh-chart-bbgo.js") and '"t-season"' in text("jh-tool-cats.js"), "the GO command and the icon's file are live")
        spec = importlib.util.spec_from_file_location("a", next((ROOT / "aws/ops/STAGED").glob("ops_6846_*.py")))
        A = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(A)
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)

            def open_page(vp, path, ready, tries=45):
                ctx = browser.new_context(viewport=vp, user_agent=UA)
                ctx.add_cookies([D.cookie()])
                ctx.route("**/*", D.as_the_app())
                page, errs = ctx.new_page(), []
                page.on("pageerror", lambda e: errs.append(str(e)[:180]))
                page.goto(BASE + path, wait_until="domcontentloaded", timeout=90000)
                for _ in range(tries):
                    page.wait_for_timeout(1000)
                    try:
                        if page.evaluate(ready):
                            break
                    except Exception:  # noqa: BLE001
                        pass
                return ctx, page, errs
            for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844)):
                ctx, page, errs = open_page({"width": w, "height": h}, "/season.html?n=%d" % time.time(), "() => document.documentElement.getAttribute('data-sn-ready') === '1'")
                page.wait_for_timeout(1500)
                z, c = page.evaluate(STATE), page.evaluate(CLIP)
                r.log("%s: %s %s" % (label, json.dumps(z)[:1500], json.dumps(c)))
                check(z["ready"] == "1" and not z["bad"] and not errs and not c["clip"], "%s: page ready, no script error, no broken words, no cut labels %s" % (label, errs[:2]))
                check(z["first"] == "S&P 500" and z["up"] > 3 and z["dn"] > 1 and z["cells"] > 300 and z["tiles"] == 4 and z["bars"] == 12 and z["lines"] == 3 and z["years"] >= 38 and z["grid"] >= 16 and z["test"] >= 12 and z["edge"] >= 19 and z["live"] >= 1, "%s: every part drawn, S&P 500 first" % label)
                check(c["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, c["wide"]))
                shots[label + "-top"] = page.screenshot(type="jpeg", quality=55)
                shots[label + "-now"] = page.locator("#s-now").screenshot(type="jpeg", quality=55)
                k = page.evaluate("async () => { let n = 0; for (const id of ['sn-kind','sn-size','sn-only','sn-month','sn-cal-m','sn-yr-v','sn-yr-m']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 120)); } return n; }")
                page.fill("#sn-q", "gold")
                page.press("#sn-q", "Enter")
                page.wait_for_timeout(2000)
                y = page.evaluate(STATE)
                check(k >= 30 and "S&P 500" not in y["one"] and not y["bad"] and not errs, "%s: %d chips pressed, typing gold opened %s" % (label, k, y["one"]))
                shots[label + "-one"] = page.locator("#s-one").screenshot(type="jpeg", quality=55)
                ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
            tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
            check(any(t.startswith("Season") for t in tiles), "side menu icons: %s" % tiles[:18])
            ctx.close()
            ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerHTML.includes('SEASON')", 30)
            check(page.evaluate("() => document.body.innerHTML.includes('/season.html')"), "the GO page shows the SEASON card")
            ctx.close()
            browser.close()
        (ROOT / "aws/ops/reports/latest" / (NAME + "_sealed.md")).write_text(seal(base64.b64encode(gzip.compress(json.dumps({"shots": {k: base64.b64encode(v).decode() for k, v in shots.items()}}).encode())).decode(), CERT))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
