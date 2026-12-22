#!/usr/bin/env python3
"""ops 15606 - Altcoins against Bitcoin proven live (Khalid, 2026-12-22, altvsbtc.com parity).

  A. provider series builds the new series (altsbtc, cryptovenues, defillama) and the search library is rebuilt once (one-off run of each)
  B. justhodl.ai/alts-vs-btc.html at desktop and phone width: every view, a coin, history with change on a year, exchanges, DEX volume,
     bitcoin and ether first, no script error, nothing off the side. Pictures go in the report (SHOT blocks).
  C. the main chart opens a new series by its library id
Changes nothing else; prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import importlib.util
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_15606_alts_vs_btc_proof"
BUCKET, BASE = "justhodl-dashboard-live", "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()
STATE_JS = """() => { try { const q = s => document.querySelector(s), n = s => document.querySelectorAll(s).length, t = s => ((q(s) || {}).textContent || '').slice(0, 260);
  return {ready: document.documentElement.getAttribute('data-av-ready'), status: t('#av-status'), read: t('#av-read'), tiles: n('#av-tiles .av-tile'), sub: t('#av-board-sub'), board: n('#av-board [data-c]'),
    first: [...document.querySelectorAll('#av-board tr[data-c]')].slice(0, 2).map(x => x.getAttribute('data-c')), breadth: n('#av-breadth tbody tr'), markets: n('#av-markets tr[data-s]'),
    path: ((q('#av-chart path') || {getAttribute: () => ''}).getAttribute('d') || '').length, note: t('#av-chart-note'), venues: n('#av-venues tbody tr'), ven: t('#av-ven-sub'), liq: n('#av-liq tbody tr'),
    liqbars: n('#av-liqchart rect'), dex: n('#av-dex tbody tr'), dexline: n('#av-dexchart path'), coin: (q('#av-coin') || {}).className, coinpath: n('#av-coinchart path'), coinrows: n('#av-coin tbody tr'),
    wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def text(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    fails, shots = [], {}
    want = (ROOT / "jh-alts-vs-btc.js").read_text().split("\n")[0][:40]
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:1500])
            if not ok:
                fails.append(t)
            return ok
        s3, lam = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda"))

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        r.section("A. series for search and charts")
        t1 = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName="justhodl-provider-series", InvocationType="Event", Payload=json.dumps({"providers": ["altsbtc", "cryptovenues", "defillama"], "force": True}).encode())
        P = {}
        while time.time() - T0 < 900:
            time.sleep(10)
            P = doc("data/library/x/index.json").get("providers") or {}
            if all((P.get(k) or {}).get("built_at") and P[k]["built_at"] > t1 for k in ("altsbtc", "cryptovenues", "defillama")):
                break
        for k in ("altsbtc", "cryptovenues", "defillama"):
            v = P.get(k) or {}
            check(v.get("status") == "built" and (v.get("built_at") or "") > t1, "%s: %s series, %s" % (k, v.get("series"), [(c["name"], c["n"]) for c in v.get("categories") or []][:8]))
        lam.invoke(FunctionName="justhodl-search-library", InvocationType="Event", Payload=b"{}")
        r.section("B. the page")
        served = False
        while time.time() - T0 < 2400:
            try:
                if want in text("%s/jh-alts-vs-btc.js?n=%d" % (BASE, time.time())) and "av-board" in text("%s/alts-vs-btc.html?n=%d" % (BASE, time.time())):
                    served = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if not check(served, "justhodl.ai serves the page"):
            sys.exit(1)
        A = load("ops_6846")
        with A.ensure_playwright(r.log)() as p:
            browser = A.launch(p, r.log)
            for label, vp in (("desktop", {"width": 1440, "height": 900}), ("phone", {"width": 390, "height": 844})):
                ctx = browser.new_context(viewport=vp, user_agent=UA, device_scale_factor=2 if label == "phone" else 1)
                page = ctx.new_page()
                errs = []
                page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
                page.goto("%s/alts-vs-btc.html?n=%d" % (BASE, time.time()), wait_until="domcontentloaded", timeout=90000)
                x = {}
                for _ in range(60):
                    try:                                       # the site's menu reloads a brand-new browser once
                        page.wait_for_timeout(1500)
                        x = page.evaluate(STATE_JS)
                    except Exception:  # noqa: BLE001
                        x = {}
                    if x.get("ready"):
                        break
                r.log("%s: %s" % (label, json.dumps(x)[:1500]))
                q = 60 if label == "desktop" else 45

                def shot(n):
                    page.wait_for_timeout(700)
                    shots["%s-%s" % (label, n)] = page.screenshot(type="jpeg", quality=q)
                check(x.get("ready") == "1" and x.get("tiles", 0) >= 10 and x.get("board", 0) >= 95, "%s: %s tiles, %s bubbles, %s" % (label, x.get("tiles"), x.get("board"), x.get("sub")))
                check(x.get("breadth") == 7 and x.get("markets", 0) >= 80 and x.get("path", 0) > 500, "%s: breadth, %s readings, history drawn: %s" % (label, x.get("markets"), x.get("note")))
                check(x.get("venues") == 11 and x.get("liq", 0) >= 20 and x.get("liqbars", 0) >= 200, "%s: exchanges %s" % (label, x.get("ven")))
                check(x.get("dex", 0) >= 80 and x.get("dexline") == 1, "%s: %s blockchains" % (label, x.get("dex")))
                check((x.get("wide") or 0) <= 0, "%s: nothing off the side (%s px)" % (label, x.get("wide")))
                shot("top")
                page.evaluate("() => document.getElementById('s-board').scrollIntoView()")
                shot("bubbles")
                for v in ("grid", "bullseye", "list"):
                    page.evaluate("v => window.JHAltsVsBtc.setView(v)", v)
                    y = page.evaluate(STATE_JS)
                    check(y.get("board", 0) >= 95 and (y.get("wide") or 0) <= 0, "%s: %s view draws %s coins" % (label, v, y.get("board")))
                    shot(v)
                check(y.get("first") == ["1", "1027"], "%s: bitcoin then ether on top of the list" % label)
                page.click("#av-board tr[data-c='5426'] th")
                for _ in range(20):
                    page.wait_for_timeout(500)
                    y = page.evaluate(STATE_JS)
                    if y.get("coinpath"):
                        break
                check(y.get("coin") == "open" and y.get("coinpath") == 1 and y.get("coinrows", 0) > 10, "%s: Solana opens with %s rows and its line against bitcoin" % (label, y.get("coinrows")))
                shot("coin")
                page.evaluate("() => { window.JHAltsVsBtc.show('breadth.1y.100'); window.JHAltsVsBtc.setMode('yoy'); document.getElementById('s-hist').scrollIntoView(); }")
                y = page.evaluate(STATE_JS)
                check(y.get("path", 0) > 300 and "change on a year" in y.get("note", ""), "%s: change on a year draws: %s" % (label, y.get("note")))
                shot("history-yoy")
                page.evaluate("() => { window.JHAltsVsBtc.setMode('level'); window.JHAltsVsBtc.show('others.d'); }")
                shot("others-d")
                for s in ("markets", "venues", "dex"):
                    page.evaluate("s => document.getElementById('s-' + s).scrollIntoView()", s)
                    shot(s)
                check(not errs, "%s: no script error%s" % (label, (": " + "; ".join(errs[:3])) if errs else ""))
                ctx.close()
            r.section("C. the main chart opens the new series")
            for sym, tag, first in (("lib:altsbtc/breadth.1y.100", "breadth", "2017"), ("lib:cryptovenues/gate.oi", "venues", "2026"), ("CRYPTOCAP:OTHERS.D", "othersd", "2017"), ("CRYPTOCAP:TOTAL", "total", "2013")):
                ctx = browser.new_context(viewport={"width": 1440, "height": 900}, user_agent=UA)
                page = ctx.new_page()
                got = []

                def keep(resp, got=got, key=sym.split(":")[1].split("/")[-1]):
                    try:
                        if key.lower() in urllib.parse.unquote(resp.url).lower() and resp.status == 200:
                            t = resp.text()
                            d = re.findall(r"(?:19|20)\d\d-\d\d-\d\d", t)
                            if len(d) > 50:
                                got.append((len(d), min(d), max(d)))
                    except Exception:  # noqa: BLE001
                        pass
                page.on("response", keep)
                page.goto("%s/chart.html?s=%s&n=%d" % (BASE, urllib.parse.quote(sym, safe=":/"), time.time()), wait_until="domcontentloaded", timeout=90000)
                body = ""
                for _ in range(30):
                    page.wait_for_timeout(1000)
                    try:
                        body = page.evaluate("() => document.body.innerText")
                    except Exception:  # noqa: BLE001
                        continue
                    if got and _ > 7:
                        break
                bad = [x for x in ("history unavailable", "no other series is substituted", "No data for") if x.lower() in body.lower()]
                check(not bad, "main chart opens %s; answers read: %s %s" % (sym, got[:3], bad))
                shots["desktop-chart-" + tag] = page.screenshot(type="jpeg", quality=60)
                ctx.close()
            browser.close()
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
