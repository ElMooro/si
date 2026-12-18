"""ops 10048 - live proof of my-heatmap.html 1.3.0 (Khalid's 2026-12-17 23:54 UTC ask: DXY, ICE BofA semi-annual yield to worst and every
other metric in his system can be added). Desktop 1440x900 and phone 390x844 with throwaway storage (no account, nothing of his changes):
type DXY and BAMLH0A0HYM2SYTW in the add box, pick them from the list, add the seven new groups, check every tile fills (value, date,
changes), compare HY yield to worst with FRED, check DXY money flow from its funds, phone add. Read only.
"""
import base64
import importlib.util
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NAME = "ops_10048_my_heatmap_metrics_proof"
safe_eval = p8040.safe_eval
GROUPS = ["Dollar and currencies", "Credit: ICE BofA", "Rates, curve", "Volatility", "Futures", "World stock indexes", "US economy"]
PICK = """(ids) => { const st = window.jhMyHeat.state(); const o = {}; ids.forEach(s => { const d = st.data[s]; const f = st.flows[s];
  o[s] = d ? {price: d.price, asOf: d.asOf, u: d.u || null, ch: d.ch || null, err: d.err || 0, day: d.day,
    flow: f ? {kind: f.kind, m1: f.w && f.w['1m'] ? f.w['1m'].v : null} : null,
    tile: ((document.querySelector('.mh-t[data-s="' + s + '"]') || {}).innerText || '').replace(/\\s+/g, ' ').slice(0, 160)} : null; }); return o; }"""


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
            if "function allSuggest" in t:
                log("my-heatmap 1.3.0 live after %d checks" % (i + 1))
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


def type_pick(page, q, want, log, problems):
    page.fill("#mh-q", "")
    page.type("#mh-q", q, delay=40)
    rows = []
    for _ in range(40):
        lib = safe_eval(page, "() => document.getElementById('mh-sug').getAttribute('data-lib')")
        rows = safe_eval(page, "() => Array.from(document.querySelectorAll('#mh-sug button')).map(b => [b.getAttribute('data-add'), b.innerText.slice(0, 110)])") or []
        if lib == "1":
            break
        page.wait_for_timeout(500)
    log("typed %r: %d rows, first %s" % (q, len(rows), rows[:6]))
    if not any(r[0] == want for r in rows):
        problems.append("%r: %s not offered" % (q, want))
        return rows
    page.click("#mh-sug button[data-add=\"%s\"]" % want)
    page.wait_for_timeout(400)
    log("message: %s" % safe_eval(page, "() => document.getElementById('mh-msg').textContent"))
    return rows


with report(NAME) as r:
    shots = {}
    problems = []
    r.section("1. site deploy")
    if not page_live(r.log):
        problems.append("1.3.0 never went live")
    fr = get_json(PROXY + "/fred?series=BAMLH0A0HYM2SYTW&obs=10")
    fl = (fr.get("bars") or [None])[-1]
    r.log("FRED HY yield to worst last: %s" % fl)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("2. desktop: type DXY and the ICE BofA code, pick them from the list")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        type_pick(page, "dxy", "DX-Y.NYB", r.log, problems)
        type_pick(page, "BAMLH0A0HYM2SYTW", "fred:BAMLH0A0HYM2SYTW", r.log, problems)
        rows = type_pick(page, "ice bofa semi", "__none__", r.log, [])
        if not any(x[0] == "fred:BAMLH0A0HYM2SYTW" for x in rows):
            problems.append("ice bofa semi: HY YTW not offered")
        page.fill("#mh-q", "")
        rows = type_pick(page, "unemployment rate", "__none__", r.log, [])
        if len(rows) < 5:
            problems.append("unemployment rate: few rows")
        page.fill("#mh-q", "")
        page.keyboard.press("Escape")
        two = ["DX-Y.NYB", "fred:BAMLH0A0HYM2SYTW"]
        got = {}
        for _ in range(90):
            got = safe_eval(page, PICK, two) or {}
            if all(v and (v.get("price") is not None or v.get("err")) and v.get("flow") for v in got.values()):
                break
            page.wait_for_timeout(1000)
        for k, v in got.items():
            r.log("%s %s" % (k, json.dumps(v)))
            if not v or v.get("err") or v.get("price") is None:
                problems.append("%s did not fill" % k)
        hy = got.get("fred:BAMLH0A0HYM2SYTW") or {}
        if fl and hy.get("price") is not None and abs(hy["price"] - fl["value"]) > 0.05:
            problems.append("HY YTW %s vs FRED %s" % (hy.get("price"), fl))
        if (got.get("DX-Y.NYB") or {}).get("flow", {}).get("kind") != "proxy":
            problems.append("DXY flow not from its funds")
        for s in two:
            page.evaluate("(s) => { const e = document.querySelector('.mh-t[data-s=\"' + s + '\"]'); if (e) e.scrollIntoView({block: 'center'}); }", s)
            page.wait_for_timeout(400)
            shots["desktop-" + ("dxy" if s.startswith("DX") else "hy-ytw")] = page.screenshot(type="jpeg", quality=64)
        r.section("3. desktop: the seven new groups")
        for g in GROUPS:
            page.evaluate("() => { document.getElementById('mh-packs').open = true; }")
            page.wait_for_timeout(200)
            page.click("#mh-packs-l button:has-text('%s')" % g)
            page.wait_for_timeout(300)
            r.log("%s: %s" % (g, safe_eval(page, "() => document.getElementById('mh-msg').textContent")))
        ids = safe_eval(page, "() => { const P = window.JHMyHeat.PACKS; const o = []; P.slice(P.findIndex(p => /Dollar and/.test(p[0]))).forEach(p => p[1].forEach(s => o.push(window.JHMyHeat.cleanSym(s)))); return o; }") or []
        res = {}
        for _ in range(240):
            res = safe_eval(page, PICK, ids) or {}
            if all(v is not None for v in res.values()):
                break
            page.wait_for_timeout(1000)
        empty, stale = [], []
        for k in ids:
            v = res.get(k)
            if not v or v.get("err") or v.get("price") is None:
                empty.append(k)
            elif v.get("asOf") and v["asOf"] < "2026-09-01":
                stale.append((k, v["asOf"]))
            r.log("%s %s" % (k, json.dumps(v)[:400]))
        r.kv(group_ids=len(ids), empty=len(empty), stale=len(stale))
        r.log("empty: %s" % empty)
        r.log("stale (before Sep 2026): %s" % stale)
        if empty:
            problems.append("%d group tiles empty" % len(empty))
        page.click("#mh-by .mh-chip[data-by='perf']")
        page.wait_for_timeout(800)
        for s, nm in (("fred:BAMLH0A0HYM2", "desktop-credit"), ("^VIX", "desktop-vol"), ("fred:UNRATE", "desktop-economy")):
            page.evaluate("(s) => { const e = document.querySelector('.mh-t[data-s=\"' + s + '\"]'); if (e) e.scrollIntoView({block: 'center'}); }", s)
            page.wait_for_timeout(400)
            shots[nm] = page.screenshot(type="jpeg", quality=64)
        r.log("desktop page errors: %s" % errs[:5])
        if errs:
            problems.append("desktop page errors")
        ctx.close()
        r.section("4. phone: add DXY and HY yield to worst")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        perrs = []
        page.on("pageerror", lambda e: perrs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        type_pick(page, "dxy", "DX-Y.NYB", r.log, problems)
        shots["phone-suggest"] = page.screenshot(type="jpeg", quality=64)
        type_pick(page, "high yield yield to worst", "fred:BAMLH0A0HYM2SYTW", r.log, problems)
        got = {}
        for _ in range(90):
            got = safe_eval(page, PICK, two) or {}
            if all(v and (v.get("price") is not None or v.get("err")) for v in got.values()):
                break
            page.wait_for_timeout(1000)
        for k, v in got.items():
            r.log("phone %s %s" % (k, json.dumps(v)[:300]))
            if not v or v.get("err") or v.get("price") is None:
                problems.append("phone %s did not fill" % k)
        page.evaluate("() => { const e = document.querySelector('.mh-t[data-s=\"DX-Y.NYB\"]'); if (e) e.scrollIntoView({block: 'center'}); }")
        page.wait_for_timeout(500)
        shots["phone-tiles"] = page.screenshot(type="jpeg", quality=64)
        r.log("phone page errors: %s" % perrs[:5])
        if perrs:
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

if not shots:
    sys.exit(1)
