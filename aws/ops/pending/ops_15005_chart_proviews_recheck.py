"""ops 15005 - recheck after 1.0.1 (newest session leaves the newest bars clear; ops 15004 was green in the browser, the tool line
waited on the deploy lane). Bloomberg-style chart views live on chart.html (Khalid, 2026-12-22 04:33 UTC: "Any other charting tool that hedge
funds and institutional investors , bloomberg terminal use that my system dont have add especially the popular ones").

  1. waits until justhodl.ai serves jh-chart-proviews.js and jh-chart-quant.js loads it; runs justhodl-tool-verdicts once (the push
     deploy lane writes its code) and reads the new rotation graph line in data/tool-verdicts.json.
  2. in a real browser (desktop 1440, phone 390) on chart.html?s=SPY: the Analysis menu lists the three views; Rotation graph (sectors
     against SPY), Seasonal years and Regression draw from real bars; GO RRG opens the rotation graph; Market Profile (TPO) and the
     session volume profile draw on the daily chart and on 30-minute bars, with the point of control inside the value area and the
     newest session's label left of the newest bar. Screenshots in SHOT blocks.
Read-only apart from the one tool-verdicts run (which rewrites its own documents).
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
safe_eval = p8040.safe_eval

NAME = "ops_15005_chart_proviews_recheck"
BASE = "https://justhodl.ai"
BUCKET = "justhodl-dashboard-live"


def s3json(s3, key):
    import gzip
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


VIEW_JS = """(v) => new Promise((res) => {
  const t0 = Date.now();
  if (!window.jhProViews) return res({err: 'no jhProViews'});
  window.jhProViews.open(v);
  (function wait() {
    const p = document.getElementById('jh-pv'), st = p && p.getAttribute('data-ready');
    if (st === '1' || st === 'err' || Date.now() - t0 > 90000) {
      const cv = p && p.querySelector('canvas');
      return res({ready: st, view: p && p.getAttribute('data-view'), text: p ? p.innerText.slice(0, 900) : '',
        rows: p ? p.querySelectorAll('table tr[data-sym]').length : 0, firstRow: p && p.querySelector('table tr') ? [].map.call(p.querySelectorAll('table tr')[1] ? p.querySelectorAll('table tr')[1].children : [], x => x.textContent).join(' | ') : '',
        tiles: p ? p.querySelectorAll('.pvtile').length : 0, points: cv ? +(cv.getAttribute('data-pv-points') || 0) : 0, lines: cv ? +(cv.getAttribute('data-pv-lines') || 0) : 0,
        width: p ? p.getBoundingClientRect().width : 0, benchBox: p && p.querySelector('[data-pvk="hra.bench"]') ? p.querySelector('[data-pvk="hra.bench"]').value : '', vw: window.innerWidth, nan: p ? /NaN|undefined/.test(p.innerText) : true, rec: !!(p && p.querySelector('[data-pv-record]'))});
    }
    setTimeout(wait, 500);
  })();
})"""

PROF_JS = """() => new Promise((res) => {
  const t0 = Date.now();
  window.jhToggleIndicator('tpo', true); window.jhToggleIndicator('svp', true);
  (function wait() {
    const P = window.jhPvProfiles;
    if ((P && P.sessions.length) || Date.now() - t0 > 30000) {
      if (!P) return res({err: 'no profiles'});
      const L = P.sessions[P.sessions.length - 1], c = document.querySelector('.jh-pv-prof');
      let lastX = null;
      try { const ch = window.jhDeskChart, b = window.lastBars; lastX = ch.timeScale().timeToCoordinate(b[b.length - 1].time); } catch (e) {}
      let sp = 6; try { const ch = window.jhDeskChart, lr = ch.timeScale().getVisibleLogicalRange(); sp = (c.clientWidth - ch.priceScale('right').width()) / (lr.to - lr.from); } catch (e) {}
      return res({n: P.sessions.length, kind: P.kind, tick: P.tick, last: L, lastBarX: lastX, spacing: sp, canvas: !!c,
        rows: [].filter.call(window.INDS || [], i => i.id === 'tpo' || i.id === 'svp').map(i => i.n + ':' + i.cat)});
    }
    setTimeout(wait, 400);
  })();
})"""

with report(NAME) as r:
    fails, shots = [], {}

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    r.section("1. served and the tool line")
    live = False
    for _ in range(80):
        try:
            if "proviews.js?v=20261222b" in p8040.get("/jh-chart-quant.js?x=%d" % time.time()) and "Seasonal years" in p8040.get("/jh-chart-proviews.js?v=20261222b&x=%d" % time.time()) \
                    and 'id: "RRG"' in p8040.get("/jh-chart-bbgo.js?x=%d" % time.time()):
                live = True
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    check(live, "justhodl.ai serves jh-chart-proviews.js, the loader in jh-chart-quant.js and GO RRG")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for _ in range(40):
        c = lam.get_function_configuration(FunctionName="justhodl-tool-verdicts")
        if c.get("LastUpdateStatus") == "Successful":
            break
        time.sleep(15)
    r.kv(tool_verdicts_code=c.get("LastModified"))
    try:
        out = lam.invoke(FunctionName="justhodl-tool-verdicts", InvocationType="RequestResponse", Payload=b"{}")
        r.log("tool-verdicts run: %s" % out["Payload"].read()[:400])
    except Exception as e:  # noqa: BLE001
        r.log("tool-verdicts run failed: %s" % e)
    row = None
    try:
        tv = s3json(s3, "data/tool-verdicts.json")
        rows = tv.get("tools") or tv.get("rows") or []
        row = next((x for x in rows if x.get("id") == "rrg"), None)
    except Exception as e:  # noqa: BLE001
        r.log("tool-verdicts read failed: %s" % e)
    r.log("rrg line: %s" % json.dumps(row)[:800])
    check(bool(row) and "Leading quadrant" in json.dumps(row), "Proven tools lists the rotation graph with its tested record")

    r.section("2. browser")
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
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(120):
                if safe_eval(page, "() => !!(window.jhProViews && window.lastBars && window.lastBars.length > 200 && window.jhKlines)"):
                    break
                page.wait_for_timeout(500)
            page.wait_for_timeout(2500)
            menu = safe_eval(page, """() => { const a = document.querySelector('#legend .leg-dia'); if (!a || !window.jhChartMenu) return null; window.jhChartMenu(a);
                return new Promise(res => setTimeout(() => { const m = document.getElementById('chartm'); res(m ? [].map.call(m.querySelectorAll('[data-pv]'), x => x.textContent) : null); }, 400)); }""")
            r.log("%s menu: %s" % (name, menu))
            check(menu and len(menu) == 3, "%s: the chart's Analysis menu lists %s" % (name, menu))
            if menu:
                shots["%s-menu" % name] = page.screenshot(type="jpeg", quality=62)
                safe_eval(page, "() => { const b = document.querySelector('#chartm [data-pv=rrg]'); if (b) b.click(); return 1; }")
                page.wait_for_timeout(300)
            for v, ok in (("rrg", lambda i: i.get("rows", 0) >= 8 and i.get("points", 0) >= 40 and "SPY (benchmark)" in (i.get("firstRow") or "") and i.get("rec")),
                          ("seag", lambda i: i.get("tiles", 0) >= 5 and i.get("lines", 0) >= 3),
                          ("hra", lambda i: i.get("tiles", 0) >= 8 and i.get("points", 0) >= 50 and i.get("benchBox") == "QQQ" and "SPY on QQQ" in (i.get("text") or ""))):
                info = page.evaluate(VIEW_JS, v) or {}
                r.log("%s %s: %s" % (name, v, json.dumps(info)[:1600]))
                check(info.get("ready") == "1" and ok(info) and not info.get("nan") and info.get("width", 9999) <= info.get("vw", 0),
                      "%s: %s draws from real bars and fits the screen" % (name, v.upper()))
                page.wait_for_timeout(600)
                shots["%s-%s" % (name, v)] = page.screenshot(type="jpeg", quality=62)
            safe_eval(page, "() => { window.jhProViews.close(); return 1; }")
            go = safe_eval(page, """() => { if (!window.jhBbGo) return null; const x = window.jhBbGo.run('RRG', null, {}); return new Promise(res => setTimeout(() => { const p = document.getElementById('jh-pv'); res({ok: x && x.ok, view: p && p.getAttribute('data-view')}); }, 1500)); }""")
            check(go and go.get("view") == "rrg", "%s: GO RRG opens the rotation graph (%s)" % (name, go))
            safe_eval(page, "() => { window.jhProViews.close(); return 1; }")
            prof = page.evaluate(PROF_JS) or {}
            r.log("%s profile daily: %s" % (name, json.dumps(prof)[:1200]))
            L = prof.get("last") or {}
            t, s = L.get("tpo") or {}, L.get("svp") or {}
            check(prof.get("kind") == "month" and t and s and t["val"] <= t["poc"] <= t["vah"] and s["val"] <= s["poc"] <= s["vah"] and prof.get("lastBarX") and L.get("x0", 1e9) < prof["lastBarX"],
                  "%s: Market Profile and session volume profile draw monthly sessions on the daily chart, POC inside the value area" % name)
            for lab, pr in (("daily", prof),):
                LL = pr.get("last") or {}
                clear = pr.get("lastBarX") is not None and LL.get("x0", 0) + LL.get("cellW", 1e9) <= pr["lastBarX"] - 3 * (pr.get("spacing") or 0) + 0.5 \
                    and LL.get("labelX", 0) + LL.get("labelW", 0) <= pr["lastBarX"] - 10
                check(clear, "%s %s: the newest session's profile and label stop before the newest bars (%s)" % (name, lab, {k: LL.get(k) for k in ("x0", "cellW", "labelX", "labelW")}))
            page.wait_for_timeout(800)
            shots["%s-profile-daily" % name] = page.screenshot(type="jpeg", quality=62)
            safe_eval(page, "() => { if (window.jhSetTf) window.jhSetTf('30m'); return 1; }")
            for _ in range(60):
                k = safe_eval(page, "() => window.jhPvProfiles && window.jhPvProfiles.kind")
                if k == "day":
                    break
                page.wait_for_timeout(1000)
            page.wait_for_timeout(1500)
            prof2 = page.evaluate(PROF_JS) or {}
            r.log("%s profile 30m: %s" % (name, json.dumps(prof2)[:1200]))
            L2 = (prof2.get("last") or {}).get("tpo") or {}
            check(prof2.get("kind") == "day" and L2 and L2.get("ibHi") is not None and L2["val"] <= L2["poc"] <= L2["vah"],
                  "%s: on 30-minute bars each trading day is a session with its initial balance" % name)
            LL = prof2.get("last") or {}
            check(prof2.get("lastBarX") is not None and LL.get("x0", 0) + LL.get("cellW", 1e9) <= prof2["lastBarX"] - 3 * (prof2.get("spacing") or 0) + 0.5 and LL.get("labelX", 0) + LL.get("labelW", 0) <= prof2["lastBarX"] - 10,
                  "%s 30m: the newest session's profile and label stop before the newest bars (%s)" % (name, {k: LL.get(k) for k in ("x0", "cellW", "labelX", "labelW")}))
            shots["%s-profile-30m" % name] = page.screenshot(type="jpeg", quality=62)
            safe_eval(page, "() => { window.jhToggleIndicator('tpo', false); window.jhToggleIndicator('svp', false); if (window.jhSetTf) window.jhSetTf('1d'); return 1; }")
            if errs:
                r.log("%s page errors: %s" % (name, errs[:5]))
                if any("proviews" in e or "jhProViews" in e or "JHProViews" in e for e in errs):
                    fails.append("%s: page errors from the new views %s" % (name, errs[:3]))
            ctx.close()
        br.close()
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(problems=len(fails), fails=fails[:12], screenshots=len(shots))
    if fails:
        r.fail("chart views: %s" % "; ".join(fails[:8]))
        sys.exit(1)
    r.ok("RRG, SEAG, HRA, Market Profile and session volume profile live on chart.html, desktop and phone")
