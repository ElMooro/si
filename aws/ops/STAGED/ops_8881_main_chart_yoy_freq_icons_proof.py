"""ops 8881 - read-only live proof: year-ago and frequency icons beside the main chart's ticker.

Khalid 2026-12-17 17:46 UTC: "On the main chart next to the ticker next value add icons for change from a year ago, % change from a
year ago, and in frequency: add W: for Weekly ending Monday, B : for Biweekly ending Monday, M: for Monthly, Q: Quarterly,
S: Semiannual, A : Annual . Also keep both drop menu".

Real clicks on the icons on FRED:DGS10 (daily), compared with FRED's own observations for the same units and frequency; SPY;
WALCL (weekly: W must stay dim); a phone. Both menus must still open. Pictures inline. Read-only; FRED key from SSM, never printed.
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
NAME = "ops_8881_main_chart_yoy_freq_icons_proof"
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


with report(NAME) as r:
    shots, fails = {}, []
    r.section("0. the site serves the new file")
    live = False
    for i in range(40):
        ui = p8040.get("/jh-fred-ui.js")
        if "QUICK_FREQS" in ui and "freqOk" in ui:
            live = True
            break
        time.sleep(30)
    r.kv(live=live)
    if not live:
        r.fail("justhodl.ai does not serve the new jh-fred-ui.js yet")
        sys.exit(1)
    k = fred_key()
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        ctx = br.new_context(viewport={"width": 1440, "height": 900})
        page = ctx.new_page()
        errs = []
        page.on("pageerror", lambda e: errs.append(str(e)[:160]))

        r.section("1. FRED:DGS10 (daily): each icon, real clicks, against FRED")
        sid = "DGS10"
        r.log("opened: %s" % wait_main(page, "FRED:" + sid))
        q0 = safe_eval(page, QREAD)
        r.log("icons: %s, box %s, both menus %s/%s" % (q0.get("icons"), q0.get("box"), q0.get("unitsMenu"), q0.get("freqMenu")))
        if not q0.get("icons") or [x.rstrip("*-") for x in q0["icons"]] != ["\u0394YoY", "%YoY", "W", "B", "M", "Q", "S", "A"]:
            fails.append("icons missing or out of order")
        if not (q0.get("unitsMenu") and q0.get("freqMenu")):
            fails.append("a drop menu is missing")
        steps = [("unit:pc1", {"units": "pc1"}, 120), ("freq:wem", {"units": "pc1", "frequency": "wem", "aggregation_method": "avg"}, 80),
                 ("freq:bwem", {"units": "pc1", "frequency": "bwem", "aggregation_method": "avg"}, 60),
                 ("freq:m", {"units": "pc1", "frequency": "m", "aggregation_method": "avg"}, 60),
                 ("freq:q", {"units": "pc1", "frequency": "q", "aggregation_method": "avg"}, 40),
                 ("freq:sa", {"units": "pc1", "frequency": "sa", "aggregation_method": "avg"}, 30),
                 ("freq:a", {"units": "pc1", "frequency": "a", "aggregation_method": "avg"}, 20),
                 ("unit:ch1", {"units": "ch1", "frequency": "a", "aggregation_method": "avg"}, 20),
                 ("freq:a", {"units": "ch1"}, 120),
                 ("freq:m", {"units": "ch1", "frequency": "m", "aggregation_method": "avg"}, 60)]
        for q, fq, n in steps:
            try:
                icon(page, q)
            except Exception as e:  # noqa: BLE001
                fails.append("click %s: %s" % (q, str(e).split("\n")[0][:120]))
                continue
            st = safe_eval(page, MAIN_READ)
            cmp_ = compare(st.get("pts"), fred(k, sid, **fq), n)
            qs = safe_eval(page, QREAD)
            r.log("%s -> mode %s, sel %s, icons %s: %s" % (q, st.get("mode"), json.dumps(qs.get("sel")), qs.get("icons"), json.dumps(cmp_)))
            if not cmp_.get("ok"):
                fails.append("DGS10 %s" % q)
            if q in ("unit:pc1", "freq:wem", "freq:m") and "dgs10-" + q not in shots:
                shots["dgs10-" + q.replace(":", "-")] = page.screenshot(type="jpeg", quality=60)
        # second click on a lit unit icon goes back to Levels
        icon(page, "unit:ch1")
        icon(page, "freq:m")
        st = safe_eval(page, MAIN_READ)
        r.log("after unclicking: mode %s, sel %s" % (st.get("mode"), json.dumps(st.get("sel"))))
        if st.get("mode") != "price":
            fails.append("second click does not go back to the price view")
        # the Units drop menu still opens
        try:
            page.click("#legend .jhfu-u > .jhfu-b", timeout=8000)
            page.wait_for_timeout(500)
            n = safe_eval(page, "() => document.querySelectorAll('.jhfu-m button[data-k=unit]').length")
            page.keyboard.press("Escape")
            page.click("#legend .jhfu-f .jhfu-b >> nth=0", timeout=8000)
            page.wait_for_timeout(500)
            n2 = safe_eval(page, "() => document.querySelectorAll('.jhfu-m button[data-k=freq]').length")
            page.keyboard.press("Escape")
            r.log("Units menu rows %s, Frequency menu rows %s" % (n, n2))
            if not (n == 9 and n2 >= 5):
                fails.append("drop menus")
        except Exception as e:  # noqa: BLE001
            fails.append("menus: %s" % str(e).split("\n")[0][:120])

        r.section("2. SPY daily: % from a year ago, quarterly")
        r.log("opened: %s" % wait_main(page, "SPY"))
        icon(page, "unit:pc1")
        icon(page, "freq:q")
        st = safe_eval(page, MAIN_READ)
        pts = st.get("pts") or []
        r.log("SPY: mode %s, %d points, last %s, %r" % (st.get("mode"), len(pts), pts[-1] if pts else None, st.get("unitText")))
        if st.get("mode") != "fu_pc1" or len(pts) < 40:
            fails.append("SPY icons")
        shots["spy-yoy-quarterly"] = page.screenshot(type="jpeg", quality=60)
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")

        r.section("3. FRED:WALCL (weekly): W cannot roll weekly to weekly, so it stays dim; B rolls up")
        r.log("opened: %s" % wait_main(page, "FRED:WALCL"))
        page.wait_for_timeout(2500)
        qs = safe_eval(page, QREAD)
        r.log("icons: %s" % qs.get("icons"))
        if not qs.get("icons") or not qs["icons"][2].endswith("-"):
            fails.append("W not dim on weekly")
        icon(page, "freq:bwem")
        st = safe_eval(page, MAIN_READ)
        cmp_ = compare(st.get("pts"), fred(k, "WALCL", frequency="bwem", aggregation_method="avg"), 40)
        r.log("B on WALCL: %s" % json.dumps(cmp_))
        if not cmp_.get("ok"):
            fails.append("WALCL B")
        safe_eval(page, "() => { window.jhFredUnits.set({unit: 'lin', freq: ''}); return true; }")
        r.kv(page_errors=errs[:6])

        r.section("4. phone")
        ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
        page = ctx.new_page()
        r.log("opened: %s" % wait_main(page, "SPY"))
        qs = safe_eval(page, QREAD)
        r.log("phone icons %s box %s width %s" % (qs.get("icons"), qs.get("box"), qs.get("vw")))
        if not qs.get("box") or qs["box"][2] > qs["vw"] + 1:
            fails.append("phone icons off the side")
        try:
            page.tap("#legend .jhfu-q [data-q='unit:pc1']", timeout=8000)
            page.wait_for_timeout(2500)
            st = safe_eval(page, MAIN_READ)
            r.log("phone tap %%YoY: mode %s" % st.get("mode"))
            if st.get("mode") != "fu_pc1":
                fails.append("phone tap")
        except Exception as e:  # noqa: BLE001
            fails.append("phone tap: %s" % str(e).split("\n")[0][:120])
        shots["phone-spy-yoy"] = page.screenshot(type="jpeg", quality=60)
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
        r.fail("year-ago and frequency icons: %s" % "; ".join(fails))
        sys.exit(1)
    r.ok("year-ago and W/B/M/Q/S/A icons beside the main chart's ticker match FRED; both menus kept; desktop and phone")
