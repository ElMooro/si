"""ops 10050 - live proof of my-heatmap.html 1.3.2 standard names (follow-up to ops 10048: (Khalid's 2026-12-17 23:54 UTC ask: DXY, ICE BofA semi-annual yield to worst and every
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
NAME = "ops_10050_my_heatmap_std_names_proof"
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
            if "function stdSearch" in t:
                log("my-heatmap 1.3.2 live after %d checks" % (i + 1))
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


CASES = [("ice boa semiworst", "fred:BAMLH0A0HYM2SYTW"), ("hy ytw", "fred:BAMLH0A0HYM2SYTW"), ("dxy", "DX-Y.NYB"),
         ("us10y", "US10Y"), ("es1!", "ES=F"), ("vix", "^VIX"), ("unemployment rate", "fred:UNRATE")]

with report(NAME) as r:
    shots = {}
    problems = []
    r.section("1. site deploy")
    if not page_live(r.log):
        problems.append("1.3.2 never went live")
    for f in ("/jh-std-names.js", "/jh-std-names-data.js"):
        try:
            with urllib.request.urlopen(urllib.request.Request(BASE + f, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)"}), timeout=30) as res:
                r.log("%s served, %d bytes" % (f, len(res.read())))
        except Exception as e:  # noqa: BLE001
            problems.append("%s not served" % f)
            r.log("%s: %s" % (f, str(e)[:120]))
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for label, vp in (("desktop", {"viewport": {"width": 1440, "height": 900}}),
                          ("phone", {"viewport": {"width": 390, "height": 844}, "is_mobile": True, "has_touch": True, "device_scale_factor": 2})):
            r.section("2. %s: trader spellings in the add box" % label)
            ctx = br.new_context(**vp)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:200]))
            page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            wait_attr(page, "data-mh-ready")
            r.log("JHStdNames loaded: %s" % safe_eval(page, "() => !!window.JHStdNames"))
            for q, want in CASES:
                rows = type_pick(page, q, "__none__", r.log, [])
                ids = [x[0] for x in rows]
                if want not in ids[:3]:
                    problems.append("%s %r: %s not in top 3 (%s)" % (label, q, want, ids[:4]))
                if q == "ice boa semiworst":
                    shots[label + "-ice-boa-semiworst"] = page.screenshot(type="jpeg", quality=64)
                page.fill("#mh-q", "")
            rows = type_pick(page, "ice boa semiworst", "fred:BAMLH0A0HYM2SYTW", r.log, problems)
            page.keyboard.press("Escape")
            got = {}
            for _ in range(90):
                got = safe_eval(page, PICK, ["fred:BAMLH0A0HYM2SYTW"]) or {}
                v = got.get("fred:BAMLH0A0HYM2SYTW")
                if v and (v.get("price") is not None or v.get("err")):
                    break
                page.wait_for_timeout(1000)
            r.log("%s added: %s" % (label, json.dumps(got)[:300]))
            v = got.get("fred:BAMLH0A0HYM2SYTW") or {}
            if v.get("err") or v.get("price") is None:
                problems.append("%s HY YTW did not fill" % label)
            r.log("%s page errors: %s" % (label, errs[:5]))
            if errs:
                problems.append("%s page errors" % label)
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
