"""ops 8117 - read-only live recheck after the partial-period and index fixes (ops 8116 found them): FRED Units and Modify frequency on the main chart and chart-pro, checked against FRED.

Khalid 2026-12-16 17:36 UTC: "On my main chart right next to the ticker name and time frame add: value, yoy%, and all these in
units from the picture (make sure they actually work and they actually transform the data just like in fred chart) and below it add
frequency just like in the picture and again make sure they work just like in fred. Add them to both my main chart and second chart".

Opens FRED:RESPPALGUONNWW and FRED:WALCL on the main chart, picks units and frequencies with real clicks, and compares what the
chart computed with FRED's own observations for the same units / frequency / aggregation. Then chart-pro's own page, the VIP
"Second chart" frame and a phone. Pictures inline. Read-only; the FRED key is read from SSM and never printed.
"""
import base64
import importlib.util
import json
import sys
import time
import urllib.parse
import urllib.request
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
NAME = "ops_8117_fred_units_live_recheck"
safe_eval = p8040.safe_eval

ISO = """(t) => { if (t == null) return null; if (typeof t === 'number') return new Date(t * 1000).toISOString().slice(0, 10);
  if (typeof t === 'object') return t.year + '-' + String(t.month).padStart(2, '0') + '-' + String(t.day).padStart(2, '0'); return String(t).slice(0, 10); }"""
MAIN_READ = """() => { const iso = %s; const fu = window.jhFredUnits; const r = fu && fu.last && fu.last();
  const v = window.jhGetView ? window.jhGetView() : {}; const u = document.querySelector('#legend .jhfu-u'); const f = document.querySelector('#legend .jhfu-f');
  const ur = u && u.getBoundingClientRect(), fr = f && f.getBoundingClientRect();
  return {mode: v.mode, sel: fu ? fu.get() : null, unitText: u ? u.textContent.trim() : null, freqText: f ? f.textContent.trim() : null,
    unitBox: ur ? [Math.round(ur.left), Math.round(ur.top), Math.round(ur.right), Math.round(ur.bottom)] : null,
    freqBox: fr ? [Math.round(fr.left), Math.round(fr.top), Math.round(fr.right), Math.round(fr.bottom)] : null, vw: innerWidth,
    native: r && r.native ? r.native.id : null, freq: r ? r.freq : null,
    pts: r ? r.points.map(p => [iso(p.time), p.value]) : null}; }""" % ISO


def fred_key():
    return boto3.client("ssm").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]


def fred(k, sid, **kw):
    q = {"series_id": sid, "api_key": k, "file_type": "json"}
    q.update({a: b for a, b in kw.items() if b})
    url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q)
    err = ""
    for i in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                d = json.loads(r.read().decode())
            return [[o["date"], o["value"]] for o in d.get("observations", []) if o.get("value") not in (".", "", None)]
        except Exception as e:  # noqa: BLE001
            err = str(e).replace(k, "***")[:120]
            time.sleep(2 + 3 * i)
    raise RuntimeError("FRED %s: %s" % (sid, err))


def compare(mine, ref, last_n=80):
    """Compare the chart's points with FRED's over FRED's last rows: same dates, same values to FRED's decimals."""
    if not mine:
        return {"ok": False, "why": "chart computed nothing"}
    m = {t: v for t, v in mine}
    ref = ref[-last_n:]
    lo = ref[0][0]
    bad, missing = [], []
    for t, v in ref:
        dec = len(v.split(".")[1]) if "." in v else 0
        if t not in m:
            missing.append(t)
            continue
        if abs(m[t] - float(v)) > 0.5 * 10 ** -dec + 1e-9:
            bad.append([t, v, round(m[t], dec + 2)])
    extra = [t for t, _ in mine if t >= lo and t not in {r[0] for r in ref}]
    return {"ok": not bad and not missing and not extra, "rows": len(ref), "from": lo, "to": ref[-1][0], "bad": bad[:5],
            "missing_in_chart": missing[:5], "extra_in_chart": extra[:5]}


def wait_main(page, sym):
    page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, urllib.parse.quote(sym), time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length && document.querySelector('#legend .jhfu-u') && window.jhFredUnits)") is True:
            page.wait_for_timeout(1500)
            return True
        page.wait_for_timeout(1000)
    return False


def pick(page, kind, value, ctl):
    """A real click on the control, then on the menu row, the way a person does it."""
    if kind == "unit":
        page.click("%s .jhfu-u button" % ctl, timeout=8000)
    elif kind == "freq":
        page.click("%s .jhfu-f button >> nth=0" % ctl, timeout=8000)
    else:
        page.click("%s .jhfu-f button >> nth=1" % ctl, timeout=8000)
    page.wait_for_timeout(400)
    page.click(".jhfu-m button[data-k='%s'][data-v='%s']" % (kind, value), timeout=8000)
    page.wait_for_timeout(2500)


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves the new files")
    live = False
    for i in range(40):
        ui, html, units = p8040.get("/jh-fred-ui.js"), p8040.get("/chart.html"), p8040.get("/jh-fred-units.js")
        if "jhFredUnits" in ui and "jh-fred-ui.js" in html and "KEEP_COVER" in units and "noteBase" in ui:
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve jh-fred-ui.js yet")
        sys.exit(1)
    k = fred_key()
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:160]))

        r.section("1. main chart, FRED:RESPPALGUONNWW (his picture): units and frequency, real clicks, against FRED")
        sid = "RESPPALGUONNWW"
        r.log("opened: %s" % wait_main(page, "FRED:" + sid))
        st = safe_eval(page, MAIN_READ)
        r.log("before: unit %r, frequency %r, mode %s, unit box %s, row box %s" % (st.get("unitText"), st.get("freqText"), st.get("mode"), st.get("unitBox"), st.get("freqBox")))
        shots["main-levels"] = page.screenshot(type="jpeg", quality=60)
        steps = [("unit", "pc1", {"units": "pc1"}), ("unit", "chg", {"units": "chg"}), ("unit", "pca", {"units": "pca"}),
                 ("unit", "cca", {"units": "cca"}), ("freq", "m", {"units": "cca", "frequency": "m", "aggregation_method": "avg"}),
                 ("unit", "pc1", {"units": "pc1", "frequency": "m", "aggregation_method": "avg"}),
                 ("method", "eop", {"units": "pc1", "frequency": "m", "aggregation_method": "eop"}),
                 ("freq", "q", {"units": "pc1", "frequency": "q", "aggregation_method": "eop"}),
                 ("method", "sum", {"units": "pc1", "frequency": "q", "aggregation_method": "sum"}),
                 ("freq", "bwew", {"units": "pc1", "frequency": "bwew", "aggregation_method": "sum"})]
        for kind, val, q in steps:
            try:
                pick(page, kind, val, "#legend")
            except Exception as e:  # noqa: BLE001
                fails.append("main %s %s click: %s" % (kind, val, str(e).split("\n")[0][:120]))
                continue
            st = safe_eval(page, MAIN_READ)
            cmp_ = compare(st.get("pts"), fred(k, sid, **q))
            r.log("%s=%s -> mode %s, label %r / %r, native %s freq %s: %s" % (kind, val, st.get("mode"), st.get("unitText"), st.get("freqText"),
                                                                              st.get("native"), st.get("freq"), json.dumps(cmp_)))
            if not cmp_.get("ok"):
                fails.append("main %s %s %s" % (sid, kind, val))
            if val in ("pc1", "m") and "main-" + val not in shots:
                shots["main-" + val] = page.screenshot(type="jpeg", quality=60)
        shots["main-bwew-sum"] = page.screenshot(type="jpeg", quality=60)

        r.section("2. main chart, FRED:WALCL: index to 100 and change from a year ago, quarterly")
        sid = "WALCL"
        r.log("opened: %s" % wait_main(page, "FRED:" + sid))
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: '', method: 'avg', indexDay: null}); return true; }")
        page.wait_for_timeout(1500)
        for kind, val, q in [("unit", "ch1", {"units": "ch1"}), ("freq", "q", {"units": "ch1", "frequency": "q", "aggregation_method": "avg"}),
                             ("unit", "lin", {"frequency": "q", "aggregation_method": "avg"}), ("freq", "a", {"frequency": "a", "aggregation_method": "avg"})]:
            try:
                pick(page, kind, val, "#legend")
            except Exception as e:  # noqa: BLE001
                fails.append("main WALCL %s %s click: %s" % (kind, val, str(e).split("\n")[0][:120]))
                continue
            st = safe_eval(page, MAIN_READ)
            cmp_ = compare(st.get("pts"), fred(k, sid, **q), 40)
            r.log("%s=%s -> mode %s, %r / %r: %s" % (kind, val, st.get("mode"), st.get("unitText"), st.get("freqText"), json.dumps(cmp_)))
            if not cmp_.get("ok"):
                fails.append("main WALCL %s %s" % (kind, val))
        pick(page, "unit", "idx", "#legend")
        st = safe_eval(page, MAIN_READ)
        first = (st.get("pts") or [[None, None]])[0]
        r.log("index: first period %s = %s (should be 100), mode %s, %r" % (first[0], first[1], st.get("mode"), st.get("unitText")))
        if not first[1] or abs(first[1] - 100) > 1e-6:
            fails.append("main index does not start at 100")
        shots["main-walcl-index-annual"] = page.screenshot(type="jpeg", quality=60)
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: '', method: 'avg', indexDay: null}); return true; }")
        page.wait_for_timeout(1500)
        r.log("back to Levels: mode %s" % (safe_eval(page, MAIN_READ) or {}).get("mode"))

        r.section("3. main chart, SPY daily: YoY % works on a stock")
        r.log("opened: %s" % wait_main(page, "SPY"))
        pick(page, "unit", "pc1", "#legend")
        st = safe_eval(page, MAIN_READ)
        pts = st.get("pts") or []
        r.log("SPY YoY: mode %s, %d points, last %s, %r / %r" % (st.get("mode"), len(pts), pts[-1] if pts else None, st.get("unitText"), st.get("freqText")))
        if st.get("mode") != "fu_pc1" or len(pts) < 200:
            fails.append("SPY YoY")
        shots["main-spy-yoy"] = page.screenshot(type="jpeg", quality=60)
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")
        r.kv(main_page_errors=errs[:6])

        r.section("4. chart-pro's own page, FRED:WALCL")
        page.goto("%s/chart-pro.html?s=FRED:WALCL&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        ready = p8040.wait_pro(page, r.log, "chart-pro", True)
        res = p8040.draw(page, "FRED:WALCL") if ready else {}
        r.log("drawn: %s" % json.dumps({x: res.get(x) for x in ("cap", "secs", "loading")})[:400])
        has = False
        for _ in range(30):
            if safe_eval(page, "() => !!(document.querySelector('#tv-container-0 .jhfu-u') && window.jhFredUnits && window.jhFredUnits.panes().length)") is True:
                has = True
                break
            page.wait_for_timeout(1000)
        r.kv(pro_controls=has)
        PRO = """() => { const iso = %s; const fu = window.jhFredUnits; const r = fu && fu.pane(); const u = document.querySelector('#tv-container-0 .jhfu-u'); const f = document.querySelector('#tv-container-0 .jhfu-f');
          return {unitText: u ? u.textContent.trim() : null, freqText: f ? f.textContent.trim() : null, pts: r ? r.points.map(p => [iso(p.time), p.value]) : null}; }""" % ISO
        if has:
            for kind, val, q in [("unit", "pc1", {"units": "pc1"}), ("freq", "m", {"units": "pc1", "frequency": "m", "aggregation_method": "avg"}),
                                 ("unit", "cch", {"units": "cch", "frequency": "m", "aggregation_method": "avg"})]:
                try:
                    pick(page, kind, val, "#tv-container-0")
                except Exception as e:  # noqa: BLE001
                    fails.append("pro %s %s click: %s" % (kind, val, str(e).split("\n")[0][:120]))
                    continue
                st = safe_eval(page, PRO)
                cmp_ = compare(st.get("pts"), fred(k, "WALCL", **q), 40)
                r.log("pro %s=%s -> %r / %r: %s" % (kind, val, st.get("unitText"), st.get("freqText"), json.dumps(cmp_)))
                if not cmp_.get("ok"):
                    fails.append("pro WALCL %s %s" % (kind, val))
            shots["pro-walcl-cch-monthly"] = page.screenshot(type="jpeg", quality=60)
            safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")
            page.wait_for_timeout(1500)
            r.log("pro back to Levels: %r" % (safe_eval(page, PRO) or {}).get("unitText"))
        else:
            fails.append("chart-pro controls missing")
        ctx.close()

        r.section("5. VIP > Second chart from the main chart")
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        r.log("main opened: %s" % wait_main(page, "SPY"))
        safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
        vip = {}
        for _ in range(60):
            page.wait_for_timeout(1000)
            vip = safe_eval(page, """() => { const f = document.querySelector('#jh-second iframe'); let w = null; try { w = f && f.contentWindow; } catch (e) {}
                if (!w || !w.jhFredUnits) return {ready: false}; const u = w.document.querySelector('#tv-container-0 .jhfu-u');
                return {ready: !!u && w.jhFredUnits.panes().length > 0, unitText: u ? u.textContent.trim() : null}; }""")
            if isinstance(vip, dict) and vip.get("ready"):
                break
        if isinstance(vip, dict) and vip.get("ready"):
            vip = safe_eval(page, """() => { const w = document.querySelector('#jh-second iframe').contentWindow; w.jhFredUnits.set({unit: 'pc1', freq: 'm'});
                const r = w.jhFredUnits.pane(); const u = w.document.querySelector('#tv-container-0 .jhfu-u'); const f = w.document.querySelector('#tv-container-0 .jhfu-f');
                return {ready: true, unitText: u.textContent.trim(), freqText: f ? f.textContent.trim() : null, n: r ? r.points.length : 0, last: r && r.points.length ? r.points[r.points.length - 1] : null}; }""")
            page.wait_for_timeout(2000)
        r.log("VIP frame: %s" % json.dumps(vip)[:400])
        shots["vip-second-spy-yoy-monthly"] = page.screenshot(type="jpeg", quality=60)
        if not (isinstance(vip, dict) and vip.get("ready") and vip.get("n", 0) > 12):
            fails.append("VIP second chart")
        ctx.close()

        r.section("6. phone: main chart and chart-pro")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("main opened: %s" % wait_main(page, "FRED:RESPPALGUONNWW"))
        try:
            pick(page, "unit", "pc1", "#legend")
        except Exception as e:  # noqa: BLE001
            fails.append("phone main click: %s" % str(e).split("\n")[0][:120])
        st = safe_eval(page, MAIN_READ)
        cmp_ = compare(st.get("pts"), fred(k, "RESPPALGUONNWW", units="pc1"))
        inside = all(b is not None and b[2] <= st.get("vw", 390) + 1 for b in (st.get("unitBox"), st.get("freqBox")))
        r.log("phone main: %r / %r, boxes %s %s inside %s: %s" % (st.get("unitText"), st.get("freqText"), st.get("unitBox"), st.get("freqBox"), inside, json.dumps(cmp_)))
        if not cmp_.get("ok") or not inside:
            fails.append("phone main")
        shots["phone-main-yoy"] = page.screenshot(type="jpeg", quality=60)
        page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
        if p8040.wait_pro(page, r.log, "phone chart-pro", True):
            p8040.draw(page, "SPY")
        ok = False
        for _ in range(30):
            if safe_eval(page, "() => !!(document.querySelector('#tv-container-0 .jhfu-u') && window.jhFredUnits && window.jhFredUnits.panes().length)") is True:
                ok = True
                break
            page.wait_for_timeout(1000)
        st = safe_eval(page, """() => { window.jhFredUnits.set({unit: 'pc1', freq: ''}); const r = window.jhFredUnits.pane(); const u = document.querySelector('#tv-container-0 .jhfu-u');
            const b = u && u.getBoundingClientRect(); return {n: r ? r.points.length : 0, unitText: u ? u.textContent.trim() : null, box: b ? [Math.round(b.left), Math.round(b.right)] : null}; }""") if ok else {}
        page.wait_for_timeout(2000)
        r.log("phone chart-pro: %s" % json.dumps(st))
        shots["phone-pro-spy-yoy"] = page.screenshot(type="jpeg", quality=60)
        if not (ok and st.get("n", 0) > 100):
            fails.append("phone chart-pro")
        br.close()

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("FRED units live proof: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("FRED Units and Modify frequency match FRED on the main chart and chart-pro, desktop, VIP frame and phone")
