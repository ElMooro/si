"""ops 10042 - my-heatmap.html round 2 (Khalid's 2026-12-17 20:17 UTC follow-up: fill the page, drop the title line, a pen on every tile
to swap it, net institutional flow with adding / dumping beside every time frame). Waits for the new justhodl-etf-universe code (6-month and
1-year flow windows), runs it once so the fund and stock flow documents carry them, then proves the page live on desktop 1440x900 and a
phone 390x844 with throwaway storage: no title line, 55 tiles, S&P 500 first, pens on every tile but the S&P 500, swap works, flow cells
filled. Changes nothing but the one engine run (its normal daily job).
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
S3 = "https://justhodl-dashboard-live.s3.amazonaws.com/"
FN = "justhodl-etf-universe"
NAME = "ops_10042_my_heatmap_flows_proof"
safe_eval = p8040.safe_eval
READ = """() => { const g = document.getElementById('mh'); if (!g) return null;
  const t = Array.from(g.querySelectorAll('.mh-t')); const box = e => { const x = e.getBoundingClientRect(); return [Math.round(x.left), Math.round(x.top), Math.round(x.width), Math.round(x.height)]; };
  const st = window.jhMyHeat ? window.jhMyHeat.state() : null;
  return {ready: g.getAttribute('data-mh-ready'), flows: g.getAttribute('data-mh-flows'), n: t.length, h1: document.querySelectorAll('main h1, .mh-wrap h1, h1').length,
    h1text: Array.from(document.querySelectorAll('h1')).map(h => h.textContent.trim()).join(' | '), list: st && st.list,
    pens: g.querySelectorAll('.mh-pen').length, legend: (document.querySelector('.mh-leg') || {}).textContent,
    tiles: t.slice(0, 60).map(x => ({s: x.getAttribute('data-s'), v: x.getAttribute('data-v'), box: box(x), pen: !!x.querySelector('.mh-pen'),
      fl: Array.from(x.querySelectorAll('.mh-c .fl')).map(f => f.className.replace('fl', '').trim() + ':' + f.textContent.trim()),
      text: x.innerText.replace(/\\s+/g, ' ').slice(0, 160)})),
    lastBottom: t.length ? Math.round(t[t.length - 1].getBoundingClientRect().bottom + scrollY) : 0,
    status: (document.getElementById('mh-status') || {}).textContent, vw: innerWidth, vh: innerHeight, sw: document.documentElement.scrollWidth}; }"""


def get_json(url):
    try:
        req = urllib.request.Request(url + ("&" if "?" in url else "?") + "nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=40) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def engine_code_new(lam, log):
    for i in range(40):
        try:
            loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
            with urllib.request.urlopen(loc, timeout=60) as res:
                z = zipfile.ZipFile(io.BytesIO(res.read()))
            src = z.read("eu_build.py").decode("utf-8", "replace")
            if "126, 252" in src:
                log("new engine code deployed after %d checks" % (i + 1))
                return True
        except Exception as e:  # noqa: BLE001
            log("code check: %s" % str(e)[:160])
        time.sleep(30)
    return False


def page_live(log):
    for i in range(40):
        try:
            req = urllib.request.Request(BASE + "/jh-my-heatmap.js?nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=25) as res:
                t = res.read().decode("utf-8", "replace")
            if "version: '1.1.0'" in t and "mh-pen" in t:
                log("my-heatmap 1.1.0 live after %d checks" % (i + 1))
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


with report(NAME) as r:
    shots = {}
    problems = []
    r.section("0. engine: 6-month and 1-year flow windows")
    lam = boto3.client("lambda", region_name="us-east-1")
    if engine_code_new(lam, r.log):
        t0 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        r.log("engine run started (async)")
        got = False
        for _ in range(36):
            time.sleep(30)
            spy = get_json(S3 + "data/etf-universe/f/SPY.json")
            if "w126" in spy:
                got = True
                r.log("SPY doc after %ds: w5 %s w20 %s w60 %s w126 %s w252 %s as_of %s" % (time.time() - t0, spy.get("w5"), spy.get("w20"), spy.get("w60"), spy.get("w126"), spy.get("w252"), spy.get("as_of")))
                break
        if not got:
            problems.append("engine run did not write w126 in 18 min")
        aapl = get_json(S3 + "data/etf-universe/s/AAPL.json")
        r.log("AAPL stock doc: flow_columns %s flows_usd %s" % (aapl.get("flow_columns"), aapl.get("flows_usd")))
        if not aapl.get("flows_usd"):
            problems.append("AAPL stock doc has no flows_usd")
        for f in ("IBIT", "GLD", "QQQ"):
            d = get_json(S3 + "data/etf-universe/f/%s.json" % f)
            r.log("%s: w5 %s w20 %s w60 %s w126 %s w252 %s" % (f, d.get("w5"), d.get("w20"), d.get("w60"), d.get("w126"), d.get("w252")))
    else:
        problems.append("new engine code never deployed")

    r.section("1. site deploy")
    if not page_live(r.log):
        problems.append("my-heatmap 1.1.0 never went live")
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        r.section("2. desktop 1440x900")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        ok = wait_attr(page, "data-mh-ready")
        okf = wait_attr(page, "data-mh-flows")
        s = safe_eval(page, READ) or {}
        tiles = s.get("tiles") or []
        r.log("ready %s flows %s: %s" % (ok, okf, json.dumps({k: s.get(k) for k in ("n", "h1", "h1text", "pens", "legend", "status", "lastBottom", "vh", "sw")})))
        for t in tiles[:12]:
            r.log("  tile %s" % json.dumps(t))
        if s.get("h1"):
            problems.append("title line still there: %s" % s.get("h1text"))
        if s.get("n", 0) < 50:
            problems.append("only %s tiles" % s.get("n"))
        if not tiles or tiles[0]["s"] != "^GSPC" or tiles[0]["pen"]:
            problems.append("S&P 500 not first or has a pen")
        if s.get("pens", 0) != s.get("n", 0) - 1:
            problems.append("pens %s of %s tiles" % (s.get("pens"), s.get("n")))
        withflow = [t for t in tiles if any(not x.startswith("na") for x in t["fl"])]
        r.log("tiles with at least one flow figure: %d of %d" % (len(withflow), len(tiles)))
        if len(withflow) < 25:
            problems.append("only %d tiles show flows" % len(withflow))
        spx = tiles[0]["fl"] if tiles else []
        if sum(1 for x in spx if not x.startswith("na")) < 4:
            problems.append("S&P 500 flows thin: %s" % spx)
        shots["desktop-top"] = page.screenshot(type="jpeg", quality=64)
        shots["desktop-full"] = page.screenshot(type="jpeg", quality=55, full_page=True)
        # hover tooltip text on one flow cell
        tip = safe_eval(page, "() => { const c = document.querySelector('.mh-t[data-s=\"AAPL\"] .mh-c span, .mh-t .mh-c span'); return c ? c.getAttribute('title') : null; }")
        r.log("flow cell tooltip: %s" % (tip or "")[:400])

        r.section("3. pen swap")
        target = next((t["s"] for t in tiles if t["s"] not in ("^GSPC",) and t["pen"]), None)
        r.log("swapping %s" % target)
        page.click(".mh-pen[data-pen='%s']" % target)
        page.wait_for_timeout(600)
        vis = safe_eval(page, "() => { const d = document.getElementById('mh-swap'); return d ? getComputedStyle(d).display + ' ' + Math.round(d.getBoundingClientRect().width) : null; }")
        r.log("swap box: %s" % vis)
        page.fill("#mh-sq", "SNOW")
        page.wait_for_timeout(5000)
        r.log("suggestions: %s" % safe_eval(page, "() => Array.from(document.querySelectorAll('#mh-ssug button')).slice(0, 4).map(b => b.textContent)"))
        shots["desktop-swap"] = page.screenshot(type="jpeg", quality=64)
        page.press("#mh-sq", "Enter")
        page.wait_for_timeout(9000)
        s2 = safe_eval(page, READ) or {}
        lst = s2.get("list") or []
        r.log("after swap: SNOW in %s, %s gone %s, count %d -> %d" % ("SNOW" in lst, target, target not in lst, len(s.get("list") or []), len(lst)))
        if "SNOW" not in lst or target in lst or len(lst) != len(s.get("list") or []):
            problems.append("pen swap failed")
        page.reload(wait_until="domcontentloaded")
        wait_attr(page, "data-mh-ready")
        lst2 = (safe_eval(page, READ) or {}).get("list") or []
        if "SNOW" not in lst2:
            problems.append("swap not kept after reload")
        r.log("desktop page errors: %s" % errs[:6])
        if errs:
            problems.append("desktop page errors")
        ctx.close()

        r.section("4. phone 390x844")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:200]))
        page.goto(BASE + "/my-heatmap.html?nc=%d" % (time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        wait_attr(page, "data-mh-ready")
        wait_attr(page, "data-mh-flows", 120)
        s = safe_eval(page, READ) or {}
        tiles = s.get("tiles") or []
        per_row = len([t for t in tiles if tiles and t["box"][1] == tiles[0]["box"][1]])
        r.log("phone: %d tiles, %d per row, widths %s, scroll width %s, h1 %s" % (len(tiles), per_row, sorted(set(t["box"][2] for t in tiles)), s.get("sw"), s.get("h1")))
        for t in tiles[:3]:
            r.log("  tile %s" % json.dumps(t))
        if per_row < 2 or (s.get("sw") or 0) > 400:
            problems.append("phone layout: %d per row, scroll width %s" % (per_row, s.get("sw")))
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
