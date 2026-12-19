"""ops 12602 - justhodl-earnings-growth 1.0.1 rerun and live proof of the S&P 500 earnings growth desk (Khalid, 2026-12-19
15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump. Also add a historical
chart for also add there whatever tools hedge funds and institutional investors use to track that", then "Also add Dxy as
indicator").

  1. waits for engine 1.0.1 (German mark's monthly average fills the pre-1999 dollar index when the daily rate is missing,
     margins carried across each quarter), runs it, logs the dollar index from 1996, the tested record and the lead test.
  2. waits for the site to serve the page, the drawer icon file, the chart panes and icons.
  3. in a real browser (desktop 1440, phone 390): earnings-growth.html draws every section (S&P 500 pinned first in the sector
     and company tables), the change-on-a-year press, a company's quarters; the side drawer shows the Earnings growth icon under
     GO and a press opens its pages; chart.html's Quant line ends with EPS and DXY, a real press turns each pane on, and the
     panes read on the S&P 500 and on AAPL (which adds the company's own read). Screenshots in SHOT blocks.
Changes nothing else.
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

NAME = "ops_12602_earnings_growth_live"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"
FN, DOC, HIST = "justhodl-earnings-growth", "data/earnings-growth.json", "data/earnings-growth/history.json"
PUSHED = datetime(2026, 12, 19, 16, 6, 0, tzinfo=timezone.utc)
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

    r.section("1. engine 1.0.1 rerun")
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 30 * 60:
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
        if check(bool(doc) and doc.get("version") == "1.0.1", "engine 1.0.1 published (%s)" % (doc or {}).get("version")):
            h = body(s3, HIST)
            ms, f = h["months"], h["fields"]
            r.log("notes %s, counts %s" % (json.dumps(doc.get("notes")), json.dumps(doc.get("counts"))))
            for m in ("1996-01", "1996-12", "1997-12", "1998-12", "1999-01", "2026-09", ms[-1]):
                if m in ms:
                    i = ms.index(m)
                    r.log("hist %s dxy %s dxy_yoy %s margin %s net %s eps_yoy %s" % (m, f["dxy"][i], f["dxy_yoy"][i], f["margin"][i], f["net"][i], f["eps_yoy"][i]))
            check(f["dxy"][ms.index("1996-01")] is not None and f["dxy_yoy"][ms.index("1996-12")] is not None, "dollar index from 1996 (its change on a year from 1996-12)")
            check(all(f["margin"][ms.index(m)] is not None for m in ("2010-01", "2010-02", "2010-03")), "margins carried across each quarter's months")
            r.log("buy and hold: %s" % json.dumps(doc["record"]["buy_hold"]))
            for g in doc["record"]["gauges"]:
                r.log("test %-15s p %s %s train %s test %s spread %s / %s now %s" % (g["id"], g.get("p"), g["verdict"], json.dumps(g.get("train")),
                      json.dumps(g.get("test")), json.dumps(g.get("spread_train")), json.dumps(g.get("spread_test")), g.get("now")))
            r.log("dxy lead: %s" % json.dumps(doc.get("dxy_lead")))
            r.log("gauges: %s" % json.dumps([(g["id"], g["value"], g["change"], g["month"]) for g in doc.get("gauges") or []]))

    r.section("2. site serves the new files")
    live = False
    for _ in range(80):
        try:
            if 'VERSION="1.6.0"' in p8040.get("/jh-chart-quant.js") and '{id:"xeps",n:"' in p8040.get("/jh-chart-engine.js") \
                    and '__jhFredUi = "1.5.7"' in p8040.get("/jh-fred-ui.js") and "eg-companies" in p8040.get("/earnings-growth.html") \
                    and 'VERSION = "1.0.0"' in p8040.get("/jh-earnings-growth.js") and '"t-earn"' in p8040.get("/jh-tool-cats.js"):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(30)
    if not check(live, "justhodl.ai serves earnings-growth.html, jh-earnings-growth.js, jh-tool-cats.js with t-earn, jh-chart-quant.js 1.6.0, the engine with xeps and jh-fred-ui 1.5.7"):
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
                      tiles: document.querySelectorAll('#eg-today .pm-tile').length,
                      canvases: ['eg-breadth','eg-eps','eg-sechist','eg-dxy','eg-erp','eg-margin','eg-beat'].map(id => document.querySelectorAll('#' + id + ' canvas').length),
                      sec_first: ((document.querySelector('#eg-sectors tbody tr') || {}).textContent || '').slice(0, 20),
                      sectors: document.querySelectorAll('#eg-sectors tbody tr').length,
                      co_first: ((document.querySelector('#eg-companies tbody tr') || {}).textContent || '').slice(0, 20),
                      co: document.querySelectorAll('#eg-companies tbody tr').length,
                      gauges: document.querySelectorAll('#eg-gauges tbody tr').length, record: document.querySelectorAll('#eg-record tbody tr').length,
                      lead: document.querySelectorAll('#eg-dxylead tbody tr').length, status: (document.getElementById('eg-status') || {}).textContent,
                      bad: /NaN|undefined|\\[object/.test(document.querySelector('.container').textContent),
                      wide: document.documentElement.scrollWidth > window.innerWidth + 4})""") or {}
            r.log("%s page: %s" % (name, json.dumps(info)[:1800]))
            check(info.get("ready") == "1" and info.get("hist") == "1" and info.get("tiles") == 8 and info.get("canvases") == [1] * 7
                  and (info.get("sec_first") or "").startswith("S&P 500") and info.get("sectors", 0) >= 12 and (info.get("co_first") or "").startswith("S&P 500")
                  and info.get("co", 0) >= 61 and info.get("gauges") == 14 and info.get("record") == 9 and info.get("lead") == 2 and not info.get("bad"),
                  "%s: every section drawn, S&P 500 first in sectors and companies" % name)
            if phone:
                check(not info.get("wide"), "phone: page fits the screen width")
            for sec in ("s-today", "s-breadth", "s-eps", "s-sectors", "s-companies", "s-gauges", "s-dxy", "s-record"):
                page.evaluate("(s) => { const e = document.getElementById(s); if (e) e.scrollIntoView({block:'start'}); }", sec)
                page.wait_for_timeout(500)
                shots["%s-page-%s" % (name, sec)] = page.screenshot(type="jpeg", quality=60)
            try:
                page.evaluate("() => { const e = document.getElementById('s-breadth'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-eg-b='yoy']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-breadth-yoy" % name] = page.screenshot(type="jpeg", quality=60)
                press("button[data-eg-b='net']", timeout=8000)
                page.wait_for_timeout(900)
                shots["%s-page-breadth-net" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: breadth view press failed (%s)" % (name, str(e)[:120]))
            try:
                page.evaluate("() => { const e = document.getElementById('s-companies'); if (e) e.scrollIntoView({block:'start'}); }")
                press("button[data-eg-f='falling']", timeout=8000)
                page.wait_for_timeout(600)
                fall = safe_eval(page, "() => [].map.call(document.querySelectorAll('#eg-companies tbody tr[data-t]'), x => x.children[3].textContent).slice(0, 40)") or []
                check(bool(fall) and all(t.startswith("FALLING") for t in fall), "%s: the Falling filter lists falling companies only (%d)" % (name, len(fall)))
                press("button[data-eg-f='all']", timeout=8000)
                page.wait_for_timeout(400)
                press("#eg-companies tbody tr[data-t]", timeout=8000)
                det = None
                for _ in range(20):
                    det = safe_eval(page, "() => { const d = document.querySelector('#eg-detail .pm-det'); return d ? {rows: d.querySelectorAll('tbody tr').length, canvas: d.querySelectorAll('canvas').length, title: (d.querySelector('h3') || {}).textContent} : null; }")
                    if det and det.get("rows"):
                        break
                    page.wait_for_timeout(500)
                check(bool(det) and det.get("rows", 0) >= 4 and det.get("canvas") == 1, "%s: a company's quarters open with a chart: %s" % (name, det))
                shots["%s-page-company" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: company press failed (%s)" % (name, str(e)[:120]))

            r.section(name + " icon under GO")
            page.evaluate("() => { try { localStorage.removeItem('jh_navicons'); } catch (e) {} }")
            page.goto("%s/earnings-growth.html?r=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(40):
                if safe_eval(page, "() => !!document.querySelector('#jhnav-tiles .jhnav-tile')") is True:
                    break
                page.wait_for_timeout(500)
            try:
                if phone:
                    page.tap(".jhnav-handle")
                else:
                    page.keyboard.press("Control+b")
                page.wait_for_timeout(800)
                tiles = safe_eval(page, "() => [].map.call(document.querySelectorAll('#jhnav-tiles .jhnav-tile'), t => t.getAttribute('data-icon'))") or []
                check("t-earn" in tiles and tiles.index("t-earn") == tiles.index("t-turns") + 1 if "t-turns" in tiles else False,
                      "%s: the Earnings growth icon sits under GO after Turns & cycles: %s" % (name, tiles))
                press('#jhnav-tiles .jhnav-tile[data-icon="t-earn"]', timeout=8000)
                page.wait_for_timeout(600)
                pan = safe_eval(page, "() => { const p = document.querySelector('.jhnav-tpanel'); return p ? {title: (p.querySelector('.jhnav-tph') || {}).textContent, links: p.querySelectorAll('.jhnav-tlink').length} : null; }")
                check(bool(pan) and "Earnings growth" in (pan.get("title") or "") and pan.get("links", 0) >= 10, "%s: a press opens its pages: %s" % (name, pan))
                shots["%s-drawer-earnings-icon" % name] = page.screenshot(type="jpeg", quality=60)
            except Exception as e:  # noqa: BLE001
                fails.append("%s: drawer check failed (%s)" % (name, str(e)[:160]))

            for sym, tag in (("%5EGSPC", "gspc"), ("AAPL", "aapl")):
                r.section("%s chart %s" % (name, tag))
                ok = False
                for _ in range(3):
                    ok = wait_chart(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not check(ok, "%s: chart.html loaded %s" % (name, tag)):
                    continue
                for pid in ["xeps", "xdxy", "xscore", "xliq", "xvts", "xpick", "xrun", "xvol", "xchop", "xspr", "xpve", "xtrend", "xbeta", "xyoy"]:
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
                page.wait_for_timeout(1500)
                if tag == "gspc":
                    ql = safe_eval(page, QLINE) or {}
                    r.log("%s Quant line: %s" % (name, json.dumps(ql)[:900]))
                    ic = ql.get("icons") or []
                    check(ic[-2:] == ["EPS", "DXY"], "%s: EPS and DXY end the Quant line (%d icons)" % (name, len(ic)))
                    if phone:
                        check((ql.get("right") or 0) <= (ql.get("w") or 0) + 2, "phone: the Quant line wraps inside the screen")
                for pid, icon, want in (("xeps", "EPS", "Earnings breadth"), ("xdxy", "DXY", "Dollar index")):
                    try:
                        press("#legend .jhfu-qt [data-q='ind:%s']" % pid, timeout=8000)
                        page.wait_for_timeout(2000)
                    except Exception as e:  # noqa: BLE001
                        fails.append("%s: press on %s failed (%s)" % (name, icon, str(e)[:160]))
                    if not safe_eval(page, "() => window.jhIndicatorOn('%s')" % pid):
                        fails.append("%s %s: pressing %s did not turn the pane on" % (name, tag, icon))
                        safe_eval(page, "() => window.jhToggleIndicator('%s', true)" % pid)
                        page.wait_for_timeout(800)
                    p = read_pane(page, pid)
                    rd = (p or {}).get("read") or ""
                    bad = (not p) or any(w in rd for w in ("could not", "NaN", "undefined", "no data", "loading")) or p.get("canvas", 0) < 1 or p.get("h", 0) < 30
                    if p and not (rd.startswith(want) or (phone and rd[:3] in ("Bre", "DXY"))):
                        bad = True
                    if p and ("earnings-growth" not in (p.get("tip") or "") or "2011-2026" not in (p.get("tip") or "")):
                        bad = True
                    if tag == "aapl" and pid == "xeps" and not phone and "AAPL:" not in rd:
                        bad = True
                    if check(not bad, "%s %s %s: %s" % (name, tag, pid, rd[:300] if p else "no pane")):
                        readings["%s-%s-%s" % (name, tag, pid)] = p
                page.evaluate("() => { const p = document.querySelector(\".osc[data-oid='xdxy']\"); if (p) p.scrollIntoView({block:'end'}); }")
                page.wait_for_timeout(800)
                shots["%s-%s-eps-dxy" % (name, tag)] = page.screenshot(type="jpeg", quality=60)
                for pid in ("xeps", "xdxy"):
                    safe_eval(page, "() => window.jhToggleIndicator('%s', false)" % pid)
            r.kv(**{"%s_errors" % name: errs[:6]})
            if [e for e in errs if "earn" in e.lower() or "quant" in e.lower() or "toolcat" in e.lower()]:
                fails.append("%s: page errors %s" % (name, errs[:3]))
            ctx.close()
        br.close()

    r.section("readings and records on hover")
    for k, p in readings.items():
        r.log("%s: %s || %s" % (k, (p.get("read") or "")[:320], (p.get("tip") or "").replace("\n", " | ")[:700]))
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("earnings growth live: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("S&P 500 earnings growth desk live: page, icon under GO, EPS and DXY panes, desktop and phone")
