"""ops 10045 - my-heatmap.html 1.2.0 live proof (Khalid's 2026-12-17 21:55 UTC ask): drag a tile to move it and it stays where he put
it, sort by performance or money flow, Treasury yields as tiles. Desktop 1440x900 and phone 390x844 with throwaway storage (no account,
nothing of his changes): add the Treasury yields group, compare the 10Y and 2Y tiles with FRED, sort by money flow and by performance,
drag with the mouse, drag the S&P 500, reload and check the order is kept, then press-and-hold drag on the phone. Read only.
"""
import base64
import importlib.util
import io
import json
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_10045_my_heatmap_drag_sort_treasuries_proof"
safe_eval = p8040.safe_eval
STATE = """() => { const A = window.jhMyHeat; if (!A) return null; const st = A.state(); const g = document.getElementById('mh');
  const pick = s => { const d = st.data[s]; const f = st.flows[s]; return d ? {price: d.price, asOf: d.asOf, ch: d.ch, pc: d.pc || null, y: d.y || 0, flow1m: f && f.w && f.w['1m'] ? f.w['1m'].v : null, kind: f && f.kind} : null; };
  return {by: st.by, pinAt: st.pinAt, sort: st.sort, shown: st.shown, list: st.list, ready: g.getAttribute('data-mh-ready'), flows: g.getAttribute('data-mh-flows'),
    chips: Array.from(document.querySelectorAll('#mh-by .mh-chip')).map(b => b.textContent + (b.classList.contains('on') ? '*' : '')),
    status: (document.getElementById('mh-status') || {}).textContent, msg: (document.getElementById('mh-msg') || {}).textContent,
    us10: pick('US10Y'), us2: pick('US2Y'), us30: pick('US30Y'), us3m: pick('US3M'),
    t10: (document.querySelector('.mh-t[data-s="US10Y"]') || {}).innerText, t2: (document.querySelector('.mh-t[data-s="US2Y"]') || {}).innerText,
    href10: (document.querySelector('.mh-t[data-s="US10Y"]') || {getAttribute: () => null}).getAttribute('href'),
    flowVals: st.shown.slice(1).map(s => { const f = st.flows[s]; const w = f && f.w && f.w[st.sort]; return w ? w.v : null; }),
    perfVals: st.shown.slice(1).map(s => { const d = st.data[s]; if (!d || !d.ch) return null; const v = d.y ? (d.pc || {})[st.sort] : d.ch[st.sort]; return v == null ? null : v; }),
    url: location.pathname}; }"""


def get_json(url):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)"})
        with urllib.request.urlopen(req, timeout=40) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def page_live(log):
    for i in range(40):
        try:
            req = urllib.request.Request(BASE + "/jh-my-heatmap.js?nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=25) as res:
                t = res.read().decode("utf-8", "replace")
            if "applyOrder(S.shared || S.list" in t:
                log("my-heatmap 1.2.0 live after %d checks" % (i + 1))
                return True
        except Exception as e:  # noqa: BLE001
            log("fetch: %s" % str(e)[:120])
        time.sleep(30)
    return False


def wait_attr(page, attr, secs=180):
    for _ in range(secs):
        s = safe_eval(page, "() => { const g = document.getElementById('mh'); return g ? g.getAttribute('%s') : null; }" % attr)
        if s == "1":
            return True
        page.wait_for_timeout(1000)
    return False


def desc(vals):
    v = [x for x in vals if x is not None]
    nulls_last = all(x is None for x in vals[len(v):]) if v else True
    return all(v[i] <= v[i - 1] + 1e-9 for i in range(1, len(v))) and nulls_last, len(v)


def center(page, sel):
    b = safe_eval(page, "() => { const e = document.querySelector('%s'); if (!e) return null; e.scrollIntoView({block: 'center'}); const r = e.getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }" % sel.replace("'", "\\'"))
    return b


def fred_last(series):
    j = get_json(PROXY + "/fred?series=%s&obs=10" % series)
    bars = j.get("bars") or []
    return bars[-1] if bars else j


with report(NAME) as r:
    shots = {}
    problems = []
    r.section("1. site deploy")
    if not page_live(r.log):
        problems.append("my-heatmap 1.2.0 never went live")
    f10, f2 = fred_last("DGS10"), fred_last("DGS2")
    r.log("FRED via proxy: DGS10 %s, DGS2 %s" % (json.dumps(f10), json.dumps(f2)))
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("2. desktop 1440x900: Treasury yields group")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        s0 = safe_eval(page, STATE) or {}
        r.log("start: by %s, chips %s, status %s" % (s0.get("by"), s0.get("chips"), s0.get("status")))
        if s0.get("by") != "perf" or len(s0.get("chips") or []) != 3:
            problems.append("sort-by chips: %s %s" % (s0.get("by"), s0.get("chips")))
        page.click("#mh-packs summary")
        page.wait_for_timeout(500)
        page.click("#mh-packs-l button:has-text('Treasury yields')")
        page.wait_for_timeout(2000)
        wait_attr(page, "data-mh-ready")
        for _ in range(60):
            s1 = safe_eval(page, STATE) or {}
            if s1.get("us10") and s1.get("us2") and s1.get("us10", {}).get("price"):
                break
            page.wait_for_timeout(1000)
        wait_attr(page, "data-mh-flows", 150)
        s1 = safe_eval(page, STATE) or {}
        r.log("msg: %s" % s1.get("msg"))
        tsy = [x for x in (s1.get("list") or []) if x.startswith("US") and x[-1] in "MY" and any(c.isdigit() for c in x)]
        r.log("treasury picks: %s" % tsy)
        for k in ("us10", "us2", "us30", "us3m"):
            r.log("  %s %s" % (k, json.dumps(s1.get(k))))
        r.log("US10Y tile: %s | href %s" % ((s1.get("t10") or "").replace("\n", " ")[:200], s1.get("href10")))
        r.log("US2Y tile: %s" % (s1.get("t2") or "").replace("\n", " ")[:200])
        if len(tsy) != 11:
            problems.append("treasury group added %d" % len(tsy))
        for key, fr in (("us10", f10), ("us2", f2)):
            d = s1.get(key) or {}
            if not d.get("price"):
                problems.append("%s has no yield" % key)
                continue
            fv = fr.get("value") if isinstance(fr, dict) else None
            if fv is None:
                r.log("no FRED value to compare for %s" % key)
            elif abs(d["price"] - fv) > (0.02 if d.get("asOf") == fr.get("date") else 0.25):
                problems.append("%s %.3f vs FRED %.3f (%s vs %s)" % (key, d["price"], fv, d.get("asOf"), fr.get("date")))
            if not (1 < d["price"] < 10):
                problems.append("%s yield out of range %s" % (key, d["price"]))
            if "%" not in (s1.get("t10") or "") or "bp" not in (s1.get("t10") or ""):
                problems.append("10Y tile does not show %% and bp")
        if not (s1.get("us10") or {}).get("kind") == "tsy":
            problems.append("10Y flow kind %s" % (s1.get("us10") or {}).get("kind"))
        page.evaluate("() => { const e = document.querySelector('.mh-t[data-s=\"US10Y\"]'); if (e) e.scrollIntoView({block: 'center'}); }")
        page.wait_for_timeout(600)
        shots["desktop-treasuries"] = page.screenshot(type="jpeg", quality=64)
        page.evaluate("() => scrollTo(0, 0)")
        page.fill("#mh-q", "10 year")
        page.wait_for_timeout(4000)
        sug = safe_eval(page, "() => Array.from(document.querySelectorAll('#mh-sug button')).slice(0, 5).map(b => b.textContent)")
        r.log("typing '10 year' suggests: %s" % sug)
        if not sug or "US10Y" not in (sug[0] or ""):
            problems.append("10 year search: %s" % sug)
        page.fill("#mh-q", "")
        page.keyboard.press("Escape")

        r.section("3. sort by money flow and by performance")
        page.click("#mh-by .mh-chip[data-by='flow']")
        page.wait_for_timeout(1200)
        sf = safe_eval(page, STATE) or {}
        okf, nf = desc(sf.get("flowVals") or [])
        r.log("flow: by %s, first %s, %d with flow, ordered %s, status %s" % (sf.get("by"), (sf.get("shown") or [])[:8], nf, okf, sf.get("status")))
        r.log("flow values (1M, first 8): %s" % (sf.get("flowVals") or [])[:8])
        if sf.get("by") != "flow" or not okf or (sf.get("shown") or [""])[0] != "^GSPC" or nf < 30:
            problems.append("money flow sort: by %s ordered %s n %s" % (sf.get("by"), okf, nf))
        shots["desktop-flow-sort"] = page.screenshot(type="jpeg", quality=64)
        page.click("#mh-sort .mh-chip[data-sort='1y']")
        page.wait_for_timeout(800)
        sf2 = safe_eval(page, STATE) or {}
        okf2, nf2 = desc(sf2.get("flowVals") or [])
        r.log("flow 1Y: first %s ordered %s n %d" % ((sf2.get("shown") or [])[:6], okf2, nf2))
        if not okf2:
            problems.append("money flow 1Y not ordered")
        page.click("#mh-by .mh-chip[data-by='perf']")
        page.click("#mh-sort .mh-chip[data-sort='1m']")
        page.wait_for_timeout(800)
        spf = safe_eval(page, STATE) or {}
        okp, npf = desc(spf.get("perfVals") or [])
        r.log("performance 1M: first %s ordered %s n %d" % ((spf.get("shown") or [])[:8], okp, npf))
        if spf.get("by") != "perf" or not okp:
            problems.append("performance sort not ordered")

        r.section("4. drag with the mouse, then reload")
        page.evaluate("() => scrollTo(0, 0)")
        page.wait_for_timeout(300)
        shown = spf.get("shown") or []
        mover, target = shown[6], shown[1]
        a = center(page, ".mh-t[data-s='%s']" % mover)
        b = center(page, ".mh-t[data-s='%s']" % target)
        r.log("drag %s (%s) onto the left half of %s (%s)" % (mover, a, target, b))
        page.mouse.move(a[0] + a[2] / 2, a[1] + a[3] / 2)
        page.mouse.down()
        steps = 14
        for i in range(1, steps + 1):
            x = a[0] + a[2] / 2 + (b[0] + 8 - (a[0] + a[2] / 2)) * i / steps
            y = a[1] + a[3] / 2 + (b[1] + b[3] / 2 - (a[1] + a[3] / 2)) * i / steps
            page.mouse.move(x, y)
            page.wait_for_timeout(30)
        page.wait_for_timeout(300)
        mid = safe_eval(page, "() => ({ghost: !!document.querySelector('.mh-ghost'), dragging: document.body.classList.contains('mh-dragging')})")
        r.log("mid drag: %s" % mid)
        shots["desktop-dragging"] = page.screenshot(type="jpeg", quality=64)
        page.mouse.up()
        page.wait_for_timeout(800)
        sd = safe_eval(page, STATE) or {}
        r.log("after drag: by %s, shown %s, url %s, msg %s" % (sd.get("by"), (sd.get("shown") or [])[:8], sd.get("url"), sd.get("msg")))
        if sd.get("by") != "mine" or (sd.get("shown") or [None, None])[1] != mover or sd.get("url") != "/my-heatmap.html" or (mid or {}).get("ghost") is not True:
            problems.append("mouse drag: by %s, spot 1 %s, url %s" % (sd.get("by"), (sd.get("shown") or [None, None])[1], sd.get("url")))
        # move the S&P 500 to the 4th spot
        a = center(page, ".mh-t[data-s='^GSPC']")
        third = (sd.get("shown") or [])[3]
        b = center(page, ".mh-t[data-s='%s']" % third)
        page.mouse.move(a[0] + a[2] / 2, a[1] + a[3] / 2)
        page.mouse.down()
        for i in range(1, 15):
            page.mouse.move(a[0] + a[2] / 2 + (b[0] + b[2] - 8 - (a[0] + a[2] / 2)) * i / 14, a[1] + a[3] / 2 + (b[1] + b[3] / 2 - (a[1] + a[3] / 2)) * i / 14)
            page.wait_for_timeout(30)
        page.mouse.up()
        page.wait_for_timeout(800)
        sd2 = safe_eval(page, STATE) or {}
        r.log("after moving the S&P 500: pinAt %s, shown %s" % (sd2.get("pinAt"), (sd2.get("shown") or [])[:8]))
        sp_at = (sd2.get("shown") or []).index("^GSPC") if "^GSPC" in (sd2.get("shown") or []) else -1
        if sp_at != 3 or sd2.get("pinAt") != 3:
            problems.append("S&P 500 drag: at %s pinAt %s" % (sp_at, sd2.get("pinAt")))
        shots["desktop-after-drag"] = page.screenshot(type="jpeg", quality=64)
        before = sd2.get("shown") or []
        # a plain click on a tile still opens its chart
        page.reload(wait_until="domcontentloaded")
        wait_attr(page, "data-mh-ready")
        page.wait_for_timeout(1500)
        sr = safe_eval(page, STATE) or {}
        r.log("after reload: by %s pinAt %s same order %s" % (sr.get("by"), sr.get("pinAt"), sr.get("shown") == before))
        if sr.get("by") != "mine" or sr.get("shown") != before:
            problems.append("order not kept after reload")
        if "%" not in (sr.get("t10") or ""):
            problems.append("10Y tile after reload: %s" % (sr.get("t10") or "")[:80])
        c = center(page, ".mh-t[data-s='%s'] .mh-n" % before[5])
        page.mouse.click(c[0] + 10, c[1] + c[3] / 2)
        page.wait_for_timeout(3000)
        r.log("plain click opened: %s" % page.url[:120])
        if "/chart.html" not in page.url:
            problems.append("a plain click no longer opens the chart: %s" % page.url[:80])
        r.log("desktop page errors: %s" % errs[:6])
        if errs:
            problems.append("desktop page errors")
        ctx.close()

        r.section("5. phone 390x844: press and hold, then drag")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        page.wait_for_timeout(1500)
        ps = safe_eval(page, STATE) or {}
        shown = ps.get("shown") or []
        cdp = ctx.new_cdp_session(page)

        def touch(kind, x, y):
            pts = [] if kind == "touchEnd" else [{"x": x, "y": y, "id": 1}]
            cdp.send("Input.dispatchTouchEvent", {"type": kind, "touchPoints": pts})

        # a quick swipe must not move a tile (the page scrolls instead)
        a = center(page, ".mh-t[data-s='%s']" % shown[5])
        page.evaluate("() => scrollTo(0, 0)")
        a = safe_eval(page, "() => { const r = document.querySelector('.mh-t[data-s=\"%s\"]').getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }" % shown[5])
        touch("touchStart", a[0] + a[2] / 2, a[1] + a[3] / 2)
        for i in range(1, 8):
            touch("touchMove", a[0] + a[2] / 2, a[1] + a[3] / 2 - 12 * i)
            page.wait_for_timeout(20)
        touch("touchEnd", 0, 0)
        page.wait_for_timeout(600)
        q = safe_eval(page, STATE) or {}
        r.log("quick swipe: by %s, order same %s" % (q.get("by"), q.get("shown") == shown))
        if q.get("by") == "mine" or q.get("shown") != shown:
            problems.append("a quick swipe moved a tile")
        page.evaluate("() => scrollTo(0, 0)")
        page.wait_for_timeout(300)
        mover, target = shown[5], shown[1]
        a = safe_eval(page, "() => { const r = document.querySelector('.mh-t[data-s=\"%s\"]').getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }" % mover)
        b = safe_eval(page, "() => { const r = document.querySelector('.mh-t[data-s=\"%s\"]').getBoundingClientRect(); return [r.left, r.top, r.width, r.height]; }" % target)
        x0, y0 = a[0] + a[2] / 2, a[1] + a[3] / 2
        touch("touchStart", x0, y0)
        page.wait_for_timeout(550)
        for i in range(1, 13):
            touch("touchMove", x0 + (b[0] + 6 - x0) * i / 12, y0 + (b[1] + b[3] / 2 - y0) * i / 12)
            page.wait_for_timeout(30)
        page.wait_for_timeout(300)
        shots["phone-dragging"] = page.screenshot(type="jpeg", quality=64)
        touch("touchEnd", 0, 0)
        page.wait_for_timeout(900)
        pd = safe_eval(page, STATE) or {}
        r.log("phone drag %s -> spot 1: by %s, shown %s, url %s" % (mover, pd.get("by"), (pd.get("shown") or [])[:6], pd.get("url")))
        if pd.get("by") != "mine" or (pd.get("shown") or [None, None])[1] != mover or pd.get("url") != "/my-heatmap.html":
            problems.append("phone press-and-hold drag failed")
        page.reload(wait_until="domcontentloaded")
        wait_attr(page, "data-mh-ready")
        page.wait_for_timeout(1000)
        pr = safe_eval(page, STATE) or {}
        r.log("phone after reload: same order %s" % (pr.get("shown") == pd.get("shown")))
        if pr.get("shown") != pd.get("shown"):
            problems.append("phone order not kept after reload")
        shots["phone"] = page.screenshot(type="jpeg", quality=64)
        r.log("phone page errors: %s" % errs[:6])
        if errs:
            problems.append("phone page errors")
        ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.log("problems: %s" % problems)
    r.ok("proof recorded, %d problems" % len(problems))

if not shots:  # the browser never ran: the probe itself failed
    sys.exit(1)
