"""ops 8882 - read-only live proof: the main chart's pro views, and the biweekly fix found by ops 8881.

Khalid 2026-12-17 17:55 UTC: "Also add any popular char features like this that hedge funds and institutions use to my chart".
New one-click icons on the frequency row: 3M / 6M annualized, Z-score, percentile in own history, drawdown from record high, Log, Rec
(US recession bands). Checked: B (biweekly) against FRED again on DGS10 and WALCL; 3M / 6M on CPIAUCSL against FRED's own levels;
Z, percentile and drawdown against the same math on the chart's own bars; Log; recession bands on SPY; Units menu; a phone.
Pictures inline. Read-only; FRED key from SSM, never printed.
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
NAME = "ops_8882_main_chart_pro_views_proof"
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


QREAD = """() => { const q = document.querySelector('#legend .jhfu-q'); const fu = window.jhFredUnits;
  const b = q ? q.getBoundingClientRect() : null;
  return {icons: q ? [...q.querySelectorAll('[data-q]')].map(x => x.textContent + (x.classList.contains('on') ? '*' : '') + (x.classList.contains('off') ? '-' : '')) : null,
    box: b ? [Math.round(b.left), Math.round(b.top), Math.round(b.right), Math.round(b.bottom)] : null, vw: innerWidth,
    unitsMenu: !!document.querySelector('#legend .jhfu-u > .jhfu-b'), freqMenu: !!document.querySelector('#legend .jhfu-f'),
    sel: fu ? fu.get() : null}; }"""


def icon(page, q):
    page.click("#legend .jhfu-q [data-q='%s']" % q, timeout=8000)
    page.wait_for_timeout(2500)



def py_pro(rows, unit):
    """the same math as jh-fred-units.js on [[iso, value], ...] (monthly 3M/6M on the calendar, the rest on every point)"""
    out = []
    if unit in ("c3a", "c6a"):
        mo = 3 if unit == "c3a" else 6
        by = {t: v for t, v in rows}
        for t, v in rows:
            y, m, d = int(t[:4]), int(t[5:7]), t[8:10]
            m2 = m - mo
            y2 = y + (m2 - 1) // 12
            m2 = (m2 - 1) % 12 + 1
            b = by.get("%04d-%02d-%s" % (y2, m2, d))
            if b and b > 0 and v > 0:
                out.append([t, ((v / b) ** (12 / mo) - 1) * 100])
        return out
    if unit == "zsc":
        n = len(rows)
        mean = sum(v for _, v in rows) / n
        sd = (sum((v - mean) ** 2 for _, v in rows) / (n - 1)) ** 0.5
        return [[t, (v - mean) / sd] for t, v in rows]
    if unit == "pct":
        import bisect
        s = []
        for t, v in rows:
            bisect.insort_right(s, v)
            if len(s) >= 20:
                out.append([t, bisect.bisect_right(s, v) / len(s) * 100])
        return out
    if unit == "ddh":
        hi = float("-inf")
        for t, v in rows:
            hi = max(hi, v)
            if hi > 0 and v > 0:
                out.append([t, (v / hi - 1) * 100])
        return out
    return out


def same(mine, ref, tol=1e-6, last_n=200):
    m = {t: v for t, v in (mine or [])}
    ref = ref[-last_n:]
    bad = [[t, round(v, 6), round(m[t], 6)] for t, v in ref if t in m and abs(m[t] - v) > tol * max(1, abs(v))]
    missing = [t for t, _ in ref if t not in m]
    return {"ok": bool(mine) and not bad and not missing, "rows": len(ref), "from": ref[0][0] if ref else None, "to": ref[-1][0] if ref else None,
            "bad": bad[:5], "missing": missing[:5]}


BARS = """() => { const iso = %s; return (window.lastBars || []).map(b => [iso(b.time), b.close != null ? b.close : b.value]); }""" % ISO
PREAD = """() => { const p = document.querySelector('#legend .jhfu-p'); const b = p ? p.getBoundingClientRect() : null;
  return {icons: p ? [...p.querySelectorAll('[data-q]')].map(x => x.textContent + (x.classList.contains('on') ? '*' : '')) : null,
    box: b ? [Math.round(b.left), Math.round(b.top), Math.round(b.right), Math.round(b.bottom)] : null, vw: innerWidth,
    view: window.jhGetView ? window.jhGetView() : null, rec: window.jhFredUnits && window.jhFredUnits.rec ? window.jhFredUnits.rec() : null,
    value: (document.querySelector('#legend .jhfu-v') || {}).textContent || ''}; }"""


def pro(page, q):
    page.click("#legend .jhfu-p [data-q='%s']" % q, timeout=8000)
    page.wait_for_timeout(2500)


def fit(page):
    safe_eval(page, "() => { try { window.jhDeskChart.timeScale().fitContent(); } catch (e) {} return true; }")
    page.wait_for_timeout(1500)


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves the new files")
    live = False
    for i in range(40):
        ui = p8040.get("/jh-fred-ui.js")
        un = p8040.get("/jh-fred-units.js")
        if "PRO_QUICK" in ui and "recessionBands" in ui and "ops 8881 (Dec 17" in un:
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve the new jh-fred-ui.js / jh-fred-units.js yet")
        sys.exit(1)
    k = fred_key()
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:160]))
        try:
            page.add_init_script("try { localStorage.removeItem('jh-main-rec'); } catch (e) {}")
        except Exception:  # noqa: BLE001
            pass

        r.section("1. B (biweekly ending Monday) against FRED again: DGS10 and WALCL")
        r.log("opened DGS10: %s" % wait_main(page, "FRED:DGS10"))
        icon(page, "unit:pc1")
        icon(page, "freq:bwem")
        st = safe_eval(page, MAIN_READ)
        c1 = compare(st.get("pts"), fred(k, "DGS10", units="pc1", frequency="bwem", aggregation_method="avg"), 60)
        r.log("DGS10 %%YoY + B: %s" % json.dumps(c1))
        if not c1.get("ok"):
            fails.append("DGS10 B")
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")
        r.log("opened WALCL: %s" % wait_main(page, "FRED:WALCL"))
        icon(page, "freq:bwem")
        st = safe_eval(page, MAIN_READ)
        c2 = compare(st.get("pts"), fred(k, "WALCL", frequency="bwem", aggregation_method="avg"), 40)
        r.log("WALCL B: %s" % json.dumps(c2))
        if not c2.get("ok"):
            fails.append("WALCL B")
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")

        r.section("2. FRED:CPIAUCSL (monthly): 3M and 6M annualized against FRED's own levels; Z, percentile, drawdown")
        r.log("opened: %s" % wait_main(page, "FRED:CPIAUCSL"))
        p0 = safe_eval(page, PREAD)
        r.log("pro icons %s box %s" % (p0.get("icons"), p0.get("box")))
        if not p0.get("icons") or [x.rstrip("*") for x in p0["icons"]] != ["3M", "6M", "Z", "%ile", "DD", "Log", "Rec"]:
            fails.append("pro icons missing or out of order")
        lv = [[t, float(v)] for t, v in fred(k, "CPIAUCSL")]
        bars = safe_eval(page, BARS) or []
        r.log("chart bars %d (%s .. %s), FRED rows %d (%s .. %s)" % (len(bars), bars[0][0] if bars else None, bars[-1][0] if bars else None,
                                                                     len(lv), lv[0][0], lv[-1][0]))
        for u in ("c3a", "c6a"):
            pro(page, "unit:" + u)
            st = safe_eval(page, MAIN_READ)
            c = same(st.get("pts"), py_pro(lv, u), 1e-6, 240)
            r.log("%s: mode %s, last %s, vs FRED levels %s" % (u, st.get("mode"), (st.get("pts") or [None])[-1], json.dumps(c)))
            if st.get("mode") != "fu_" + u or not c.get("ok"):
                fails.append("CPI " + u)
            if u == "c3a":
                pro(page, "x:rec")
                fit(page)
                shots["cpi-3m-annualized-recessions"] = page.screenshot(type="jpeg", quality=60)
                rs = (safe_eval(page, PREAD) or {}).get("rec") or {}
                r.log("recession bands on CPI: %s" % json.dumps({k2: rs.get(k2) for k2 in ("on", "source", "periods", "bands")}))
                pro(page, "x:rec")
        for u in ("zsc", "pct", "ddh"):
            pro(page, "unit:" + u)
            st = safe_eval(page, MAIN_READ)
            c = same(st.get("pts"), py_pro(bars, u), 1e-6, 240)
            r.log("%s: mode %s, last %s, vs the same math on the chart's bars %s" % (u, st.get("mode"), (st.get("pts") or [None])[-1], json.dumps(c)))
            if st.get("mode") != "fu_" + u or not c.get("ok"):
                fails.append("CPI " + u)
            if u == "zsc":
                shots["cpi-zscore"] = page.screenshot(type="jpeg", quality=60)
        pro(page, "unit:ddh")
        st = safe_eval(page, MAIN_READ)
        if st.get("mode") != "price":
            fails.append("second click does not go back to the price")
        r.log("second click on DD: mode %s" % st.get("mode"))
        # the Units menu: FRED's nine plus five pro views
        try:
            page.click("#legend .jhfu-u > .jhfu-b", timeout=8000)
            page.wait_for_timeout(500)
            n = safe_eval(page, "() => [document.querySelectorAll('.jhfu-m button[data-k=unit]:not([data-pro])').length, document.querySelectorAll('.jhfu-m button[data-pro]').length, /Pro views/.test((document.querySelector('.jhfu-m')||{}).textContent||'')]")
            page.keyboard.press("Escape")
            r.log("Units menu: FRED rows, pro rows, heading = %s" % n)
            if n != [9, 5, True]:
                fails.append("Units menu")
        except Exception as e:  # noqa: BLE001
            fails.append("menu: %s" % str(e).split("\n")[0][:120])

        r.section("3. SPY: drawdown from record high, Log scale, recession bands")
        r.log("opened: %s" % wait_main(page, "SPY"))
        bars = safe_eval(page, BARS) or []
        pro(page, "unit:ddh")
        st = safe_eval(page, MAIN_READ)
        c = same(st.get("pts"), py_pro(bars, "ddh"), 1e-6, 400)
        worst = min(st.get("pts") or [[None, 0]], key=lambda x: x[1])
        r.log("SPY drawdown: %d points from %s, deepest %s, last %s, check %s" % (len(st.get("pts") or []), bars[0][0] if bars else None, worst,
                                                                               (st.get("pts") or [None])[-1], json.dumps(c)))
        if st.get("mode") != "fu_ddh" or not c.get("ok"):
            fails.append("SPY drawdown")
        pro(page, "x:rec")
        fit(page)
        ps = safe_eval(page, PREAD) or {}
        rec = ps.get("rec") or {}
        r.log("Rec: %s" % json.dumps(rec))
        lst = rec.get("list") or []
        shots["spy-drawdown-recessions"] = page.screenshot(type="jpeg", quality=60)
        # daily SPY keeps a minimum bar width, so the whole record does not fit on one screen:
        # bands are drawn for the dates on screen; move the window to 2006-2012 for the 2008 band
        safe_eval(page, "() => { try { window.jhDeskChart.timeScale().setVisibleRange({from: Date.UTC(2006,0,3)/1000, to: Date.UTC(2012,0,3)/1000}); } catch (e) {} return true; }")
        page.wait_for_timeout(1500)
        rec2 = (safe_eval(page, PREAD) or {}).get("rec") or {}
        r.log("Rec with 2006-2012 on screen: %s" % json.dumps(rec2))
        lst2 = rec2.get("list") or []
        shots["spy-drawdown-2008-recession"] = page.screenshot(type="jpeg", quality=60)
        if not rec.get("on") or not any(x.startswith("2020-0") for x in lst) or not any(x.startswith("2008-01") for x in lst2):
            fails.append("recession bands on SPY")
        pro(page, "unit:ddh")
        pro(page, "x:log")
        v1 = (safe_eval(page, PREAD) or {}).get("view") or {}
        fit(page)
        shots["spy-log-recessions"] = page.screenshot(type="jpeg", quality=60)
        pro(page, "x:log")
        v2 = (safe_eval(page, PREAD) or {}).get("view") or {}
        r.log("Log: scale %s, then back to %s" % (v1.get("scale"), v2.get("scale")))
        if str(v1.get("scale")) != "1" or str(v2.get("scale")) != "0":
            fails.append("Log icon")
        pro(page, "x:rec")
        r.kv(page_errors=errs[:6])

        r.section("4. phone")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % wait_main(page, "SPY"))
        ps = safe_eval(page, PREAD) or {}
        r.log("phone pro icons %s box %s width %s" % (ps.get("icons"), ps.get("box"), ps.get("vw")))
        if not ps.get("box") or ps["box"][2] > ps["vw"] + 1:
            fails.append("phone pro icons off the side")
        try:
            page.tap("#legend .jhfu-p [data-q='unit:zsc']", timeout=8000)
            page.wait_for_timeout(2500)
            st = safe_eval(page, MAIN_READ)
            r.log("phone tap Z: mode %s, last %s" % (st.get("mode"), (st.get("pts") or [None])[-1]))
            if st.get("mode") != "fu_zsc":
                fails.append("phone tap")
        except Exception as e:  # noqa: BLE001
            fails.append("phone tap: %s" % str(e).split("\n")[0][:120])
        shots["phone-spy-zscore"] = page.screenshot(type="jpeg", quality=60)
        br.close()
    if errs:
        r.log("page errors: %s" % errs[:6])

    for name, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (name, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("pro views: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("pro views live on the main chart: 3M/6M match FRED, Z/percentile/drawdown match the math, Log and recession bands work; B matches FRED; desktop and phone")
