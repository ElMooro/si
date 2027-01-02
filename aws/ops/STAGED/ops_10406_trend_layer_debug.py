"""ops 10406 - debug: why the Trend price-chart layer draws nothing live. Earlier: ops 10405 (after) / ops 10404 - pictures of the Trend indicator (Core six, xtrend) as it stands before the Dec 22 rebuild, and the
chart's own daily bars for five more coins (ETH, SOL, XRP, DOGE, ADA) so the rebuild can be scored on them offline.
Phase is set by PHASE below: "before" takes the live site as it is; "after" (ops 10405) waits for jh-chart-six.js 1.2.0.
Read-only (the proof browser's own saved layout is the only thing that changes).
"""
import base64, gzip, importlib.util, json, sys, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
_s = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_s)
_src = open(_s.origin).read().split("\nwith report(")[0].split("\nif __name__")[0]
exec(compile(_src, _s.origin, "exec"), p8040.__dict__)
BASE = "https://justhodl.ai"
PHASE = "after"
NAME = "ops_10406_trend_layer_debug"
safe_eval = p8040.safe_eval
IDS = ["xrun", "xvol", "xchop", "xspr", "xpve", "xtrend"]
ONLY_TREND = """(ids) => { ids.forEach(id => window.jhToggleIndicator(id, id === 'xtrend')); return ids.map(id => window.jhIndicatorOn(id)); }"""
READ = """() => { const p = document.querySelector('.osc[data-oid="xtrend"]'); const v = p && p.querySelector('.osc-v');
  const svg = document.querySelector('#chart svg') || null; const s = [].map.call(document.querySelectorAll('#chart svg'), x => x.innerHTML).join('');
  return {read: v ? v.textContent : null, tip: v ? (v.title || '').slice(0, 2500) : null, svgLen: s.length, boxes: (s.match(/rgba\\(240,180,41/g) || []).length,
          strip: (s.match(/height="4" fill="#(26a69a|ef5350|f0b429)"/g) || []).length, breaks: /breaks up above/.test(s),
          summ: (window.JHSix && window.lastBars) ? window.JHSix.summary(window.lastBars) : null, ver: window.JHSix && window.JHSix.version}; }"""
DUMP = """async (syms) => { const out = {}; for (const s of syms) { try { const d = await window.jhKlines(s, '1d');
  out[s] = (d || []).filter(b => b && b.close > 0).map(b => [typeof b.time === 'number' ? b.time : Math.floor(Date.parse(b.time) / 1000), b.open, b.high, b.low, b.close]); }
  catch (e) { out[s] = 'err ' + e; } } return out; }"""

DBG = """async () => { const out = {};
  const sc = [].map.call(document.scripts, x => x.src).filter(x => /jh-chart-engine|jh-chart-six/.test(x)); out.src = sc;
  for (const u of sc) { try { const t = await (await fetch(u)).text(); out[u.split('/').pop().slice(0, 80)] = {len: t.length, trOn: t.includes('trOn'), trendSvg: t.includes('trendSvg')}; } catch (e) { out.err = String(e); } }
  const pv = document.getElementById('patov'); out.patov = pv ? {len: pv.innerHTML.length, parent: pv.parentNode && pv.parentNode.id, w: pv.getAttribute('width'), h: pv.getAttribute('height')} : null;
  out.svgs = [].map.call(document.querySelectorAll('#chart svg'), x => (x.id || '?') + ':' + x.innerHTML.length);
  try { const lb = window.lastBars || []; out.lb = lb.length; out.lb0 = lb[0]; out.lbz = lb[lb.length - 1];
    const s = window.JHSix.trendSvg(lb, {w: 1000, h: 600, xy: (t, p) => ({x: 500, y: 300})}); out.fakeLen = s.length;
    const r = window.JHSix.trend(lb.filter(b => b && isFinite(b.close)), {}); out.lastState = r.state[r.state.length - 1];
  } catch (e) { out.callErr = String(e); }
  return out; }"""


def wait(page, url):
    page.goto(url, wait_until="domcontentloaded", timeout=90000)
    for _ in range(90):
        if safe_eval(page, "() => !!((window.lastBars||[]).length > 250 && window.JHSix && window.jhToggleIndicator)") is True:
            page.wait_for_timeout(3000)
            return True
        page.wait_for_timeout(1000)
    return False


with report(NAME) as r:
    shots, fails, reads = {}, [], {}
    if PHASE == "after":
        live = False
        for i in range(50):
            if 'VERSION="1.2.0"' in p8040.get("/jh-chart-six.js") and "window.JHSix.trendSvg(lastBars" in p8040.get("/jh-chart-engine.js"):
                live = True
                break
            time.sleep(30)
        r.kv(live=live)
        if not live:
            r.fail("justhodl.ai does not serve jh-chart-six.js 1.2.0 and the engine's Trend layer yet")
            sys.exit(1)
    sp = p8040.ensure_playwright(r.log)
    with sp() as pw:
        br = p8040.launch(pw, r.log)
        for name, vw, vh, phone in (("desktop", 1440, 900, False), ("phone-390", 390, 844, True)):
            r.section(name)
            kw = dict(viewport={"width": vw, "height": vh})
            if phone:
                kw.update(is_mobile=True, has_touch=True, device_scale_factor=2)
            ctx = br.new_context(**kw)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:160]))
            runs = [("BTC-USD", "1d")] if phone else [("BTC-USD", "1d"), ("^GSPC", "1d")]
            for sym, tf in runs:
                ok = False
                for _ in range(3):
                    ok = wait(page, "%s/chart.html?s=%s&nocache=%d" % (BASE, sym.replace("^", "%5E"), time.time() * 1000))
                    if ok:
                        break
                    page.wait_for_timeout(15000)
                if not ok:
                    fails.append("%s %s: chart did not load bars" % (name, sym))
                    continue
                if tf != "1d":
                    safe_eval(page, "(t) => { window.jhSetTf && window.jhSetTf(t); return true; }", tf)
                    page.wait_for_timeout(6000)
                on = safe_eval(page, ONLY_TREND, IDS)
                page.wait_for_timeout(4000)
                rd = safe_eval(page, READ) or {}
                try:
                    r.log("debug %s %s: %s" % (name, sym, json.dumps(page.evaluate(DBG))[:3000]))
                except Exception as e:  # noqa: BLE001
                    r.log("debug failed %s" % str(e)[:300])
                key = "%s %s %s" % (name, sym, tf)
                reads[key] = rd
                r.log("%s: %s" % (key, json.dumps({k: rd.get(k) for k in ("ver", "read", "svgLen", "boxes", "strip", "breaks")})))
                r.log("%s summary trend: %s" % (key, json.dumps((rd.get("summ") or {}).get("trend"))))
                if not rd.get("read") or any(w in (rd.get("read") or "") for w in ("could not draw", "loading", "NaN", "undefined")):
                    fails.append("%s: readout %r" % (key, rd.get("read")))
                if PHASE == "after" and not phone and rd.get("strip", 0) < 1:
                    fails.append("%s: no history strip on the price chart" % key)
                shots["%s-%s-%s-%s" % (PHASE, name, sym.replace("^", "").replace("-USD", "").lower(), tf)] = page.screenshot(type="jpeg", quality=62)
            if not phone:
                coins = safe_eval(page, DUMP, ["ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD", "ADA-USD", "BTC-USD"]) if PHASE == "before" else None
                if coins:
                    blob = base64.b64encode(gzip.compress(json.dumps(coins).encode())).decode()
                    r.log("coin bars: %s" % json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in coins.items()}))
                    r.lines.append("<!-- COINS %d" % len(blob))
                    for i in range(0, len(blob), 3000):
                        r.lines.append(blob[i:i + 3000])
                    r.lines.append("COINS-END -->")
            r.kv(page_errors=errs[:6])
            ctx.close()
        br.close()
    r.section("hover (BTC daily, desktop)")
    r.log(((reads.get("desktop BTC-USD 1d") or {}).get("tip") or "").replace("\n", " | ")[:2500])
    for nm, img in shots.items():
        b64 = base64.b64encode(img).decode()
        r.lines.append("<!-- SHOT %s %d bytes" % (nm, len(img)))
        for i in range(0, len(b64), 3000):
            r.lines.append(b64[i:i + 3000])
        r.lines.append("SHOT-END -->")
    r.kv(fails=fails)
    if fails:
        r.fail("trend %s: %s" % (PHASE, "; ".join(fails[:12])))
        sys.exit(1)
    r.ok("trend %s: pictures on desktop and phone (BTC daily and weekly, S&P 500, gold, ETH)" % PHASE)
