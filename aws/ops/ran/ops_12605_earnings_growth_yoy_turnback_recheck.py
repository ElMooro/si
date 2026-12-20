"""ops 12605 - recheck of ops 12604 after the engine deploy queue cleared; justhodl-earnings-growth 1.1.1 rerun (adds "earnings turn back": a strong negative link, in both periods, between a
change on a year and the next 6 months' change in S&P 500 earnings growth); otherwise as ops 12603: and live proof of the change from a year ago on the S&P 500 earnings growth
desk (Khalid, 2026-12-20 15:04 UTC: "Add change from a year ago to sp500 earning breadth and growth and all the indicators").

  1. waits for engine 1.1.0, runs it, logs every indicator's change on a year and its tested record (rule, turns, lead on
     earnings; 1996-2010 and 2011 on, nothing picked).
  2. waits for the site to serve jh-earnings-growth.js 1.1.0, the page's year-ago section and jh-chart-quant.js with the
     earnings panes' Level / Change on a year switch.
  3. in a real browser (desktop 1440, phone 390): every "Change on a year" press on earnings-growth.html (breadth, earnings
     growth, sector history, gauges charts, dollar), the company columns and filter, the sector change columns and the new
     record table; chart.html on the S&P 500: the EPS pane's Change on a year switch and the DXY pane's Level switch.
     Screenshots in SHOT blocks. Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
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

NAME = "ops_12605_earnings_growth_yoy_turnback_recheck"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
FN, DOC, HIST = "justhodl-earnings-growth", "data/earnings-growth.json", "data/earnings-growth/history.json"
PUSHED = datetime(2026, 12, 20, 15, 44, 0, tzinfo=timezone.utc)
T0 = time.time()
PANE = """(id) => { const p = document.querySelector(".osc[data-oid='" + id + "']"); if (!p) return null;
  const h = p.querySelector('.osc-host'), v = p.querySelector('.osc-v');
  return {read: v ? v.textContent : '', tip: v ? (v.title || '') : '', h: h ? Math.round(h.getBoundingClientRect().height) : 0,
          canvas: p.querySelectorAll('canvas').length}; }"""
QLINE = """() => { const q = document.querySelector('#legend .jhfu-qt'); if (!q) return null; const b = [].slice.call(q.querySelectorAll('[data-q]'));
  return {icons: b.map(x => x.textContent), right: Math.round(q.getBoundingClientRect().right), w: window.innerWidth}; }"""


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def wait_chart(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 100 && window.JHQuant && window.JHQuant.egTip && window.jhToggleIndicator)") is True:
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
    import boto3
    fails, shots, readings = [], {}, {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. engine 1.1.1 rerun")
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 45 * 60:
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
            ready = True
            break
        time.sleep(30)
    if check(ready, "engine redeployed after %s" % PUSHED.isoformat()):
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        doc = None
        while time.time() - t1 < 10 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    time.sleep(8)
                    doc = body(s3, DOC)
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        if check(bool(doc) and doc.get("version") == "1.1.1", "engine 1.1.1 published (%s)" % (doc or {}).get("version")):
            yr = doc.get("yoy_record") or {}
            r.log("counts %s" % json.dumps(doc.get("counts")))
            r.log("hold (all months): %s" % json.dumps(yr.get("buy_hold")))
            for x in yr.get("items") or []:
                tr, te = x.get("train") or {}, x.get("test") or {}
                r.log("YOY %-9s now %s ago %s chg %s %s (%s) good_now %s | verdict %s marks %s lead %s | last turn %s" % (
                    x["id"], x.get("value"), x.get("year_ago"), x.get("change"), x.get("unit"), x.get("month"), x.get("now"),
                    x.get("verdict"), x.get("marks"), x.get("earnings_lead"), json.dumps(x.get("last_turn"))))
                r.log("    reverts %s" % x.get("earnings_reverts"))
                for h, p in (("train", tr), ("test", te)):
                    r.log("    %s rule %s hold %s | verdict %s | turns up %s (%s) down %s (%s) any %s | earn hit %s base %s | corr %s n %s" % (
                        h, json.dumps(p.get("rule")), json.dumps(p.get("hold")), p.get("verdict"), p.get("fwd_up"), p.get("n_up"),
                        p.get("fwd_down"), p.get("n_down"), p.get("fwd_all"), p.get("earn_hit"), p.get("earn_base"), p.get("corr"), p.get("n_corr")))
            check(len(yr.get("items") or []) == 15, "15 indicators carry a year-ago record")
            r.log("gauges: %s" % json.dumps([(g["id"], g["value"], g["year_ago"], g["change"], g.get("change_pct"), g["month"]) for g in doc.get("gauges") or []]))
            co = [c for c in doc.get("companies") or [] if c.get("dg") is not None]
            check(len(co) > 400, "%d companies carry growth a year ago and its change" % len(co))
            r.log("sectors: %s" % json.dumps([(s_["sector"], s_["net"], s_.get("net_ago"), s_["med_g"], s_.get("med_g_ago")) for s_ in doc.get("sectors") or []]))

    r.section("2. site serves the new files")
    live = False
    for _ in range(80):
        try:
            if "slower earnings growth" in p8040.get("/jh-chart-quant.js") and 'VERSION = "1.1.0"' in p8040.get("/jh-earnings-growth.js") \
                    and "EARNINGS TURN BACK" in p8040.get("/jh-earnings-growth.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves jh-earnings-growth.js 1.1.0, the page's year-ago section and the panes' switch"):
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
            press = page.tap if phone else page.click

            r.section(name + " earnings-growth.html")
            page.goto("%s/earnings-growth.html?nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => document.body.getAttribute('data-eg-ready') && document.body.getAttribute('data-eg-hist')"):
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(2000)
            info = safe_eval(page, """() => ({ready: document.body.getAttribute('data-eg-ready'), hist: document.body.getAttribute('data-eg-hist'),
                      tiles: document.querySelectorAll('#eg-today .pm-tile').length, onyear: (document.getElementById('eg-today').textContent.match(/on a year/g) || []).length,
                      gauges: document.querySelectorAll('#eg-gauges tbody tr').length, yoy: document.querySelectorAll('#eg-yoyrec tbody tr').length, turnback: (document.getElementById('eg-yoyrec').textContent.match(/EARNINGS TURN BACK/g) || []).length,
                      yoy_first: ((document.querySelector('#eg-yoyrec tbody tr') || {}).textContent || '').slice(0, 60),
                      co_head: [].map.call(document.querySelectorAll('#eg-companies thead th'), x => x.textContent).join('|'),
                      sec_head: [].map.call(document.querySelectorAll('#eg-sectors thead th'), x => x.textContent).join('|'),
                      sp_row: ((document.querySelector('#eg-companies tbody tr') || {}).textContent || '').slice(0, 80),
                      bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:2000]))
            check(info.get("ready") == "1" and info.get("hist") == "1" and info.get("tiles") == 8 and info.get("onyear", 0) >= 6
                  and info.get("gauges") == 19 and info.get("yoy") == 15 and info.get("turnback", 0) >= 3 and "Change in growth on a year" in (info.get("co_head") or "")
                  and "Net change on a year" in (info.get("sec_head") or "") and (info.get("sp_row") or "").startswith("S&P 500") and not info.get("bad"),
                  "%s: year-ago tiles, 19 gauges, 15-row record, company and sector change columns, S&P 500 first" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec, btn, host in (("s-breadth", "button[data-eg-b='yoy']", "eg-breadth"), ("s-eps", "button[data-eg-e='yoy']", "eg-eps"),
                                   ("s-sectors", "button[data-eg-s='yoy']", "eg-sechist"), ("s-gauges", "button[data-eg-g='yoy']", "eg-erp"),
                                   ("s-dxy", "button[data-eg-d='yoy']", "eg-dxy")):
                try:
                    page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                    page.wait_for_timeout(400)
                    press(btn, timeout=8000)
                    page.wait_for_timeout(900)
                    st = safe_eval(page, "(a) => { const b = document.querySelector(a[0]); const h = document.getElementById(a[1]); return {on: !!(b && b.classList.contains('on')), canvas: h ? h.querySelectorAll('canvas').length : 0, empty: h ? !!h.querySelector('.pm-empty') : true}; }", [btn, host]) or {}
                    check(st.get("on") and st.get("canvas") == 1 and not st.get("empty"), "%s: %s Change on a year draws (%s)" % (name, sec, st))
                    if sec == "s-gauges":
                        page.evaluate("() => { const e = document.getElementById('eg-beat'); if (e) e.scrollIntoView({block:'center'}); }")
                        page.wait_for_timeout(400)
                        shots["%s-yoy-gauges-beat-margin" % name] = page.screenshot(type="jpeg", quality=60)
                        page.evaluate("() => { const e = document.getElementById('eg-erp'); if (e) e.scrollIntoView({block:'center'}); }")
                        page.wait_for_timeout(400)
                    shots["%s-yoy-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
                except Exception as e:  # noqa: BLE001
                    fails.append("%s: %s press failed (%s)" % (name, sec, str(e)[:120]))
            try:
                page.evaluate("() => { const e = document.getElementById('s-companies'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-eg-f='faster']", timeout=8000)
                page.wait_for_timeout(600)
                n_f = safe_eval(page, "() => document.querySelectorAll('#eg-companies tbody tr[data-t]').length") or 0
                check(n_f > 10, "%s: the Growth faster than a year ago filter lists %d companies" % (name, n_f))
                shots["%s-yoy-companies-faster" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-eg-f='all']", timeout=8000)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: companies filter failed (%s)" % (name, str(e)[:120]))
            for sec in ("s-today", "s-sectors", "s-gauges", "s-yoy"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)

            r.section(name + " chart panes")
            ok = False
            for _ in range(3):
                ok = wait_chart(page, "%s/chart.html?s=%%5EGSPC&nocache=%d" % (BASE, time.time() * 1000))
                if ok:
                    break
                page.wait_for_timeout(15000)
            if check(ok, "%s: chart.html loaded the S&P 500" % name):
                for pid in ["xeps", "xdxy", "xscore", "xliq", "xvts", "xpick", "xrun", "xvol", "xchop", "xspr", "xpve", "xtrend", "xbeta", "xyoy", "xrgm", "xspry"]:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.evaluate("() => { try { localStorage.removeItem('jh_egm_xeps'); localStorage.removeItem('jh_egm_xdxy'); } catch (e) {} }")
                page.wait_for_timeout(1200)
                for pid, icon in (("xeps", "EPS"), ("xdxy", "DXY")):
                    try:
                        press("#legend .jhfu-qt [data-q='ind:%s']" % pid, timeout=8000)
                        page.wait_for_timeout(2000)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s: press on %s failed (%s)" % (name, icon, str(e)[:160]))
                    if not safe_eval(page, "() => window.jhIndicatorOn('%s')" % pid):
                        safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                        page.wait_for_timeout(800)
                    read_pane(page, pid)
                for pid, mode, want in (("xeps", "yoy", "Change from a year ago: net breadth"), ("xdxy", "level", "Dollar index")):
                    try:
                        press(".osc[data-oid='%s'] .jhq-egm button[data-egm='%s']" % (pid, mode), timeout=8000)
                        page.wait_for_timeout(2500)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s: %s %s switch press failed (%s)" % (name, pid, mode, str(e)[:160]))
                    p = read_pane(page, pid)
                    rd = (p or {}).get("read") or ""
                    on = safe_eval(page, "(a) => { const b = document.querySelector(\".osc[data-oid='\" + a[0] + \"'] .jhq-egm button[data-egm='\" + a[1] + \"']\"); return b ? b.style.color : null; }", [pid, mode])
                    bad = (not p) or any(w in rd for w in ("could not", "NaN", "undefined", "no data", "loading")) or p.get("canvas", 0) < 1
                    if p and not (rd.startswith(want) or (phone and rd[:6] in ("Breadt", "DXY 10", "DXY 9", "DXY 11"))):
                        bad = True
                    if pid == "xeps" and p and "slower earnings growth" not in (rd + (p.get("tip") or "")):
                        bad = True
                    if pid == "xdxy" and p and "a year ago" not in rd and not phone:
                        bad = True
                    if check(not bad, "%s %s %s view: %s (button %s)" % (name, pid, mode, rd[:320] if p else "no pane", on)):
                        readings["%s-%s-%s" % (name, pid, mode)] = p
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xdxy']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-chart-eps-yoy-dxy-level" % name] = page.screenshot(type="jpeg", quality=60)
                for pid, mode in (("xeps", "level"), ("xdxy", "yoy")):
                    try:
                        press(".osc[data-oid='%s'] .jhq-egm button[data-egm='%s']" % (pid, mode), timeout=8000)
                    except Exception:  # noqa: BLE001
                        pass
                    page.wait_for_timeout(1200)
                for pid in ("xeps", "xdxy"):
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            r.kv(**{"%s_errors" % name: errs[:6]})
            if [e for e in errs if "earn" in e.lower() or "quant" in e.lower()]:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()

    r.section("readings")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:360], (p.get("tip") or "").replace("\n", " | ")[:900]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("earnings growth year-ago live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("change from a year ago live on the earnings growth desk and its chart panes, desktop and phone")
