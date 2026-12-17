"""ops 10046 - recheck after 3c57ee88: a pick added from a group gets its money flow at once. Based on ops 10045, the my-heatmap.html 1.2.0 live proof (Khalid's 2026-12-17 21:55 UTC ask): drag a tile to move it and it stays where he put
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
NAME = "ops_10046_my_heatmap_treasury_flow_recheck"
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
            if "fbusy = Math.max(0, fbusy - 1)" in t:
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
        problems.append("fix never went live")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("2. add the Treasury yields group, then sort by money flow")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        wait_attr(page, "data-mh-flows", 150)
        page.click("#mh-packs summary")
        page.wait_for_timeout(500)
        page.click("#mh-packs-l button:has-text('Treasury yields')")
        got = {}
        for _ in range(90):
            got = safe_eval(page, """() => { const st = window.jhMyHeat.state(); const o = {}; ['US1M','US3M','US2Y','US5Y','US10Y','US30Y'].forEach(s => { const f = st.flows[s]; o[s] = f ? {kind: f.kind, n: f.n, m1: f.w && f.w['1m'] ? f.w['1m'].v : null, y1: f.w && f.w['1y'] ? f.w['1y'].v : null} : null; }); return o; }""") or {}
            if all(v and v.get("kind") for v in got.values()):
                break
            page.wait_for_timeout(1000)
        for k, v in got.items():
            r.log("%s %s" % (k, json.dumps(v)))
            if not v or v.get("kind") != "tsy":
                problems.append("%s flow %s" % (k, v))
        page.click("#mh-by .mh-chip[data-by='flow']")
        page.wait_for_timeout(1200)
        sf = safe_eval(page, STATE) or {}
        okf, nf = desc(sf.get("flowVals") or [])
        r.log("money flow 1M: %d with flow, ordered %s, first 12 %s" % (nf, okf, (sf.get("shown") or [])[:12]))
        r.log("Treasury spots: %s" % {s: (sf.get("shown") or []).index(s) for s in ("US1M", "US2Y", "US10Y", "US30Y") if s in (sf.get("shown") or [])})
        tip = safe_eval(page, "() => { const c = document.querySelector('.mh-t[data-s=\"US10Y\"] [title*=\"Treasury funds\"]'); return c ? c.getAttribute('title') : null; }")
        r.log("10Y flow tooltip: %s" % tip)
        if not okf or nf < 55:
            problems.append("flow sort n %s ordered %s" % (nf, okf))
        page.evaluate("() => { const e = document.querySelector('.mh-t[data-s=\"US10Y\"]'); if (e) e.scrollIntoView({block: 'center'}); }")
        page.wait_for_timeout(500)
        shots["desktop-treasury-flow"] = page.screenshot(type="jpeg", quality=64)
        r.log("page errors: %s" % errs[:5])
        if errs:
            problems.append("page errors")
        ctx.close()
        br.close()
    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.log("problems: %s" % problems)
    r.ok("recheck recorded, %d problems" % len(problems))

if not shots:
    sys.exit(1)
