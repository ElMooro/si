#!/usr/bin/env python3
"""ops 19763 - Risk on, risk off 2.0.0 proven live (Khalid, 2027-01-01 20:45 UTC: "they must have sustained 1998 crisis, 2008, 2019 crisis"): the page at 1440, 390
and 360 pixels through the sign-in door, with the crises, his own lists and every other part drawn and every chip pressed; some crisis results worked out a second
time from the closes another engine keeps; and the same call on Market regime, Final decisions and Best trades. Writes nothing. Pictures stay with the run that asked
for them (RO_SHOTS), never here."""
from pathlib import Path
import gzip
import importlib.util
import json
import os
import signal
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BASE, BUCKET = "ops_19763_risk_on_off_crises_proof", "https://justhodl.ai", "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
OUT = os.environ.get("RO_SHOTS")
T0 = time.time()
STATE = """() => { const n = s => document.querySelectorAll(s).length, t = s => ((document.querySelector(s) || {}).textContent || '').slice(0, 900);
  return {ready: document.documentElement.getAttribute('data-ro-ready'), one: document.documentElement.getAttribute('data-ro-one'), err: String(window.__roErr || ''), status: t('#ro-status'), now: t('#ro-now'), flip: t('#ro-flip-words'), others: t('#ro-others-sub'),
    svg: ['cells','m','my','map','spx','score','falls'].map(k => [k, n('#ro-' + k + ' *')]), votes: n('#ro-votes tr.pick'), spells: n('#ro-spells tbody tr'), assets: n('#ro-assets tbody tr'), flips: n('#ro-flip tr.pick'), rest: n('#ro-others tbody tr'), crises: n('#ro-crises tbody tr'), panels: n('#ro-panels svg path'), lists: n('#ro-lists tbody tr'), tiles: n('#ro-lists-tiles button'), before: n('#ro-before tbody tr'), top: t('#ro-assets tbody th'),
    bad: (document.body.innerText.match(/undefined|NaN|Infinity|\\[object/g) || []).length, wide: document.documentElement.scrollWidth - document.documentElement.clientWidth}; }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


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
        doc = get("data/risk-on-off.json")
        c, V = doc["call"], [m for m in doc["metrics"] if m["votes"]]
        r.log("document %s, closes to %s, %s, notes %s, missing %s" % (doc["generated_at"], doc["as_of"], {k: c[k] for k in ("state", "since", "on", "off", "of", "more", "near")}, doc["notes"], doc["missing"]))
        # some votes worked out a second time from other copies of the data
        def rows(sym):
            return [(a, float(b)) for a, b in get("asset-returns-bank/%s.json.gz" % urllib.parse.quote(sym, safe=""))["rows"] if b and a <= doc["as_of"]]
        by = {m["id"]: m for m in doc["metrics"]}
        spx = rows("^GSPC")
        avg = sum(b for _, b in spx[-200:]) / 200
        check(abs(avg / by["spx"]["line"] - 1) < 1e-4 and (spx[-1][1] > avg) == (by["spx"]["vote"] > 0), "S&P 500 %.2f against its average %.2f: the same vote" % (spx[-1][1], avg))
        cu, au = dict(rows("HGUSD")), dict(rows("GCUSD"))
        days = [d for d, _ in spx if d in cu and d in au][-200:]
        q = [cu[d] / au[d] for d in days]
        check((q[-1] > sum(q) / len(q)) == (by["cugold"]["vote"] > 0), "copper against gold: the same vote")
        vix = [b for d, b in rows("^VIX") if d in dict(spx)][-252:]
        check(abs(sum(vix) / len(vix) / by["vix"]["line"] - 1) < .005 and (vix[-1] < sum(vix) / len(vix)) == (by["vix"]["vote"] > 0), "VIX: the same line and vote")
        check(c["on"] == sum(m["vote"] > 0 for m in V) and c["off"] == sum(m["vote"] < 0 for m in V) and abs((c["on"] - c["off"]) / c["of"] - c["score"]) < .001, "the votes add up to the balance")
        # two crisis results worked out a second time: half-way down, was the S&P 500 under its average and the VIX over its own?
        for what, a, b in (("c98", "1998-07-17", "1998-10-08"), ("c20", "2020-02-19", "2020-03-23")):
            px = [x for x in spx if a <= x[0] <= b]
            half = next(d for d, v in px if v <= (px[0][1] + min(v for _, v in px)) / 2)
            old = [v for d, v in spx if d <= half][-200:]
            fear = [v for d, v in rows("^VIX") if d <= half and d in dict(spx)][-252:]
            check((old[-1] < sum(old) / 200) == bool(by["spx"]["crisis"][what].get("half")) and (fear[-1] > sum(fear) / len(fear)) == bool(by["vix"]["crisis"][what].get("half")) and half == next(x for x in doc["crises"] if x["id"] == what)["half"], "%s: half-way on %s, the S&P 500 and the VIX as the page has them" % (what, half))
        check(c["of"] == 28 and not doc["slipped"] and all(m["crisis"]["all3"] for m in V), "all %d votes held up in 1998, 2008 and 2020" % len(V))
        li = get("data/risk-on-off/lists.json")
        check(li["onoff"]["of"] > 200 and li["onoff"]["read"] > 200 and not any(k in x for x in li["rows"] for k in ("v", "close", "rows")), "his lists: %s" % json.dumps(li["onoff"]))
        rv, bt, dd = get("data/regime-verdict.json"), get("data/best-trades.json"), get("data/decision-desk.json")
        topic = next((x for x in dd.get("topics") or [] if x.get("id") == "risk"), {})
        want = {"on": ("up", "buy"), "off": ("down", "wait")}[c["state"]]
        check(rv["headline"]["risk_call"] == want[0] and rv["headline"].get("by", {}).get("since") == c["since"], "Market regime gives the same call: %s" % rv["headline"]["text"])
        check(topic.get("call") == want[0], "Final decisions gives the same call: %s" % topic.get("label"))
        check(bt["market"]["action"] == want[1] and (bt["market"].get("by") or {}).get("on") == c["on"], "Best trades follows it: %s" % bt["market"]["action"])

        def text(name):
            with urllib.request.urlopen(urllib.request.Request("%s/%s?n=%d" % (BASE, name, time.time()), headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=60) as z:
                return z.read().decode("utf-8", "replace")
        mine = (ROOT / "jh-risk-on-off.js").read_text(encoding="utf-8").split("*/", 1)[1][:4000]
        for _ in range(24):
            try:
                live = mine in text("jh-risk-on-off.js")
            except Exception:  # noqa: BLE001
                live = False
            if live:
                break
            time.sleep(15)
        check(live, "justhodl.ai serves this version of the page's script")
        go = text("jh-chart-bbgo.js")
        check('id: "ONOFF"' in go and 'id: "RISKON"' in go, "GO commands ONOFF and RISKON are live")
        check("t-onoff" in text("jh-tool-cats.js"), "the icon's file is live")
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
                R = "() => document.documentElement.getAttribute('data-ro-one') === 'spx' && document.documentElement.getAttribute('data-ro-ready') === '1'"
                for label, w, h in (("desktop", 1440, 900), ("phone", 390, 844), ("small", 360, 740)):
                    ctx, page, errs = open_page({"width": w, "height": h}, "/risk-on-off.html?n=%d" % time.time(), R)
                    page.wait_for_timeout(1500)
                    z = page.evaluate(STATE)
                    r.log("%s: %s" % (label, json.dumps({k: v for k, v in z.items() if k != "now"})[:1500]))
                    check(z["ready"] == "1" and not z["err"] and not z["bad"] and not errs, "%s: page ready, no script error, no broken words %s" % (label, errs[:2]))
                    check(all(k[1] > 14 for k in z["svg"]) and z["votes"] == len(doc["metrics"]) and z["spells"] == len(doc["spells"]) and z["assets"] >= 15 and z["flips"] >= 6 and z["rest"] >= 6 and z["crises"] == len(V) + 3 and z["panels"] == 4 and z["lists"] == 61 and z["tiles"] == len(li["lists"]) and z["before"] == 2 and z["top"].startswith("S&P 500"), "%s: every chart drawn, %d metrics, %d calls, %d markets, %d other readings" % (label, z["votes"], z["spells"], z["assets"], z["rest"]))
                    check(z["wide"] <= 0, "%s: nothing off the side (%s px)" % (label, z["wide"]))
                    check(("RISK ON" if c["state"] == "on" else "RISK OFF") in z["now"] and "%d of %d metrics say risk on" % (c["on"], c["of"]) in z["now"], "%s: the first lines say the document's call and votes" % label)
                    for s in ("now", "crises", "flip", "votes", "lists", "one", "map", "past", "assets", "record", "others", "method"):
                        page.evaluate("(function(){document.getElementById('s-%s').scrollIntoView()})()" % s)
                        shot(page, "%s-%s" % (label, s))
                    k = page.evaluate("async () => { let n = 0; for (const id of ['ro-cr','ro-li','ro-lr','ro-grp','ro-oner','ro-pastr','ro-pastv','ro-assetp','ro-asseto']) for (let i = 0; i < document.querySelectorAll('#' + id + ' button').length; i++) { document.querySelectorAll('#' + id + ' button')[i].click(); n++; await new Promise(z => setTimeout(z, 50)); } document.querySelectorAll('#ro-grp button')[0].click(); document.querySelector('#ro-votes [data-id=hy] th').click(); return n; }")
                    page.wait_for_timeout(2500)
                    y = page.evaluate(STATE)
                    check(k >= 38 and y["one"] == "hy" and not y["err"] and not y["bad"], "%s: %d chips pressed, junk bond yields opened with their history" % (label, k))
                    shot(page, "%s-hy" % label)
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/carry-trade.html?n=%d" % time.time(), "() => !!window.JHToolCats && document.querySelectorAll('.jhnav-tile').length > 5", 30)
                tiles = page.evaluate("() => [...document.querySelectorAll('.jhnav-tile')].map(x => x.textContent.trim().slice(0, 28))")
                check(any("Risk on, risk off" in t for t in tiles), "side menu icons: %s" % tiles[:14])
                page.evaluate("() => { const b = document.querySelector('.jhnav-handle'); if (b) b.click(); }")
                page.wait_for_timeout(1500)
                shot(page, "icon")
                ctx.close()
                for path, sel, word in (("/regime-verdict.html", "#rv-head", "metrics say risk on"), ("/best-trades.html", "body", "metrics say so"), ("/decisions.html", "body", "Risk o")):
                    ctx, page, errs = open_page({"width": 1440, "height": 900}, "%s?n=%d" % (path, time.time()), "() => ((document.querySelector('%s') || {}).innerText || '').includes('%s')" % (sel, word), 40)
                    got = page.evaluate("() => (document.querySelector('%s') || {}).innerText || ''" % sel)
                    check((word in got or "metrics say risk on" in got) and not errs, "%s shows the same call, no script error %s" % (path, errs[:2]))
                    shot(page, path.strip("/").split(".")[0])
                    ctx.close()
                ctx, page, errs = open_page({"width": 1440, "height": 900}, "/bb-go.html?n=%d" % time.time(), "() => document.body.innerText.includes('ONOFF') || document.body.innerText.length > 4000", 30)
                page.wait_for_timeout(1500)
                check(page.evaluate("() => document.body.innerHTML.includes('ONOFF')"), "the GO page shows the ONOFF card")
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
