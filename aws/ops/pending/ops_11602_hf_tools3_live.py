"""ops 11602 - live proof of the third batch of hedge fund tools (Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and
institutional investors tools that my system dont have. Start with the most popular ones"): calendar effects, VIX term
structure, SKEW, risk appetite, CAPE valuation, Fed net liquidity.

chart.html in a real browser (desktop 1440 and phone 390): the Quant icon line carries six new icons after Picks with each tool's
record on hover; a real press on Liq and VIXc turns their panes on; all six new panes draw on the S&P 500 and NVDA with a readout
and the record on hover. Then quant-tools.html renders the two new sections (six tiles, six scorecard rows, six gauges with the
change-on-a-year view). Screenshots in SHOT blocks. Changes nothing.
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_11602_hf_tools3_live"
BASE = "https://justhodl.ai"
ALL = ["xmom", "xvt", "xgarch", "xreg", "xhurst", "xcarry", "xcvar", "kalm", "xvrp", "xcorr", "xcusum", "xcred", "xpain", "xfrag", "xpick"]
NEW = ["xcal", "xvts", "xskew", "xrai", "xval", "xliq"]
ICONS = ["Mom", "VolT", "GARCH", "Regime", "Hurst", "Carry", "Kalman", "CVaR", "VRP", "Corr", "CUSUM", "Credit", "Pain", "Frag", "Picks",
         "Cal", "VIXc", "SKEW", "RiskOn", "CAPE", "Liq"]
WANT = {"xcal": "Calendar", "xvts": "VIX term structure", "xskew": "SKEW", "xrai": "Risk appetite", "xval": "CAPE", "xliq": "Fed net liquidity"}
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'); if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]'));
  return {icons: b.map(x => x.textContent), shown: q.getBoundingClientRect().height > 0, titles: b.slice(15).every(x => /Tested/.test(x.title || '') && /Verdict/.test(x.title || '')),
          right: Math.round(q.getBoundingClientRect().right), w: window.innerWidth}; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.ids_timing && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(2500)
            return True
        page.wait_for_timeout(1000)
    return False


def read_pane(page, pid):
    p = None
    for _ in range(45):
        p = page.evaluate(PANE, pid)
        if p and p.get("read") and "loading" not in p["read"]:
            break
        page.wait_for_timeout(1000)
    return p


with report(NAME) as r:
    fails, shots, readings = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("0. engine 1.2.0 with timing.json's 'now' block (deploy after 13:35 UTC), one run")
    import boto3
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    import gzip as _gz

    def timing_has_now():
        try:
            raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/quant-tools/timing.json")["Body"].read()
            doc = json.loads(_gz.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            return bool(doc.get("now")) and doc.get("version") == "1.2.0"
        except Exception:  # noqa: BLE001
            return False
    t0 = time.time()
    seen, good = None, timing_has_now()
    while not good and time.time() - t0 < 50 * 60:
        cfg = lam.get_function(FunctionName="justhodl-quant-tools")["Configuration"]
        mod = cfg["LastModified"]
        if mod != seen and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful") and mod[:16] >= "2026-12-19T13:20":
            seen = mod
            r.log("running the engine deployed at %s" % mod)
            t1 = time.time()
            lam.invoke(FunctionName="justhodl-quant-tools", InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 12 * 60:
                try:
                    if s3.head_object(Bucket="justhodl-dashboard-live", Key="data/quant-tools/timing.json")["LastModified"].timestamp() > t1:
                        time.sleep(5)
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(15)
            good = timing_has_now()
            r.log("timing.json has today's block: %s" % good)
            continue
        time.sleep(30)
    if not check(good, "data/quant-tools/timing.json carries today's block (engine 1.2.0 with the second deploy)"):
        sys.exit(1)

    r.section("1. site serves the new files and the engine file")
    live = False
    for _ in range(70):
        try:
            if 'VERSION="1.3.0"' in p8040.get("/jh-chart-quant.js") and '{id:"xliq",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.3"' in p8040.get("/jh-fred-ui.js") and "qt-tim-today" in p8040.get("/quant-tools.html") \
                    and 'VERSION = "1.2.0"' in p8040.get("/jh-quant-tools.js") and '"now"' in p8040.get("/data/quant-tools/timing.json"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-chart-quant.js 1.3.0, the engine with the six new panes, jh-fred-ui 1.5.3, the new page and timing.json"):
        sys.exit(1)

    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            for sym, tag in (("%5EGSPC", "gspc"), ("NVDA", "nvda")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                for pid in ALL + NEW + ["xrun", "xvol", "xchop", "xspr", "xpve", "xtrend", "xbeta", "xyoy"]:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.wait_for_timeout(1500)
                if tag == "gspc":
                    ql = safe_eval(page, QLINE) or {}
                    r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
                    check(ql.get("icons") == ICONS and ql.get("shown") and ql.get("titles"), "%s: 21 Quant icons, the 6 new ones with tested records (%s)" % (name, ql.get("icons")))
                    if phone:
                        check((ql.get("right") or 0) <= (ql.get("w") or 0) + 2, "phone: the Quant line wraps inside the screen (right %s of %s)" % (ql.get("right"), ql.get("w")))
                    for q in ("ind:xliq", "ind:xvts"):
                        try:
                            (page.tap if phone else page.click)("#legend .jhfu-qt [data-q='%s']" % q, timeout=8000)
                            page.wait_for_timeout(2000)
                        except Exception as e:  # noqa: BLE001
                            fails.append("%s: press on %s failed (%s)" % (name, q, str(e)[:160]))
                        check(safe_eval(page, "() => window.jhIndicatorOn('%s')" % q.split(":")[1]) is True, "%s: pressing %s turned its pane on" % (name, q))
                for pid in NEW:
                    if not safe_eval(page, "() => window.jhIndicatorOn('%s')" % pid):
                        safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                        page.wait_for_timeout(800)
                for pid in NEW:
                    p = read_pane(page, pid)
                    rd = (p or {}).get("read") or ""
                    bad = (not p) or (not rd) or any(w in rd for w in ("could not", "NaN", "undefined", "needs", "no data")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                    if p and not (WANT[pid] in rd or phone):
                        bad = True
                    if p and not ("Verdict:" in (p.get("tip") or "")):
                        bad = True
                    if check(not bad, "%s %s %s: %s" % (name, tag, pid, rd[:300] if p else "no pane")):
                        readings["%s-%s-%s" % (name, tag, pid)] = p
                page.evaluate("() => window.scrollTo(0, 0)")
                shots["%s-%s-top" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xliq']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-%s-panes" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                for pid in NEW:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            r.kv(**{"%s_page_errors" % name: errs[:6]})
            if [e for e in errs if "quant" in e.lower()]:
                fails.append("%s: page errors from the quant panes %s" % (name, errs[:3]))

            r.section(name + " quant-tools.html")
            page.goto("%s/quant-tools.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.documentElement.getAttribute('data-qt-ready') && document.documentElement.getAttribute('data-qt-timing')"):
                    break
                page.wait_for_timeout(1000)
            info = safe_eval(page, """() => ({ready: document.documentElement.getAttribute('data-qt-ready'), timing: document.documentElement.getAttribute('data-qt-timing'),
                      tiles: document.querySelectorAll('#qt-tim-today .qt-tile').length, score: document.querySelectorAll('#qt-tim-score tbody tr').length,
                      verdicts: [].map.call(document.querySelectorAll('#qt-tim-score .qt-v'), x => x.textContent),
                      tileText: [].map.call(document.querySelectorAll('#qt-tim-today .qt-tile'), x => x.textContent.slice(0, 140)),
                      gauges: ['qt-t-liq','qt-t-vts','qt-t-rai','qt-t-skew','qt-t-cape','qt-t-ecy'].map(i => document.getElementById(i) ? document.getElementById(i).querySelectorAll('canvas').length : 0),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:1800]))
            check(info.get("ready") == "1" and info.get("timing") == "1" and info.get("tiles") == 6 and info.get("score") == 6 and info.get("gauges") == [1] * 6,
                  "%s: timing sections ready, 6 tiles, 6 scorecard rows (%s), 6 gauges" % (name, info.get("verdicts")))
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            page.evaluate("() => { const e = document.getElementById('s-timing'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-timing" % name] = page.screenshot(type="jpeg", quality=60)
            page.evaluate("() => { const e = document.getElementById('s-timing-hist'); if (e) e.scrollIntoView({block:'start'}); }")
            page.wait_for_timeout(600)
            shots["%s-page-gauges" % name] = page.screenshot(type="jpeg", quality=60)
            try:
                (page.tap if phone else page.click)("[data-qt-tm='yoy']", timeout=8000)
                page.wait_for_timeout(900)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: change-on-a-year press failed (%s)" % (name, str(e)[:120]))
            shots["%s-page-gauges-yoy" % name] = page.screenshot(type="jpeg", quality=60)
            ctx.close()
        br.close()

    r.section("readings and records on hover")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:320], (p.get("tip") or "").replace("\n", " | ")[:400]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("hedge fund tools batch 3: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("third batch live on chart.html desktop and phone and on quant-tools.html")
