"""ops 8112 - live proof: chart-pro's Bloomberg-style volume panel (consolidated volume, FINRA dark-pool layer) and the main
chart's panning after commit c6ab40fe.

Khalid, Dec 16 2026: 15:12 UTC "On the second chart i want you to update the volume as bloomberg have it ... second chart only
dont touch main chart volume"; 15:18 UTC "It had to be accurate as bloomberg volume"; "Also if you can add institutional volume";
14:17 UTC "4 hour chart is extremely slow to move".
Checks: (1) chart-pro on a desktop, SPY/AAPL 1D, NVDA 1W, BTCUSD 1D and 1W: the volume panel is there under the price, its last
finished bars equal Yahoo's consolidated volume (asked here directly, not through the site), the legend reads Volume and SMAVG (15),
stocks carry FINRA dark-pool bars; (2) the VIP Second chart frame on the main chart shows the panel and the main chart has none;
(3) a phone; (4) BTCUSD 4h/1h/12h panning on the main chart. Read-only. Pictures go in the report.
"""
import base64
import importlib.util
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)
_s = importlib.util.spec_from_file_location("p8098", str(ROOT / "aws/ops/STAGED/ops_8098_timeframe_speed_proof.py"))
_t = importlib.util.spec_from_file_location("p8108", str(ROOT / "aws/ops/STAGED/ops_8108_smooth_pan_proof.py"))

NAME = "ops_8112_chart_pro_volume_and_pan_proof"
BASE = "https://justhodl.ai"
STATE_JS = """() => { try { const p = State.activeChartPane || 0, st = window.jhProVol && window.jhProVol.state(p); if (!st) return {none: true, vol: !!window.jhProVol};
  const pane = document.querySelector('.jhv-pane'); const r = pane ? pane.getBoundingClientRect() : null;
  let inner = null; try { const H = State._charts[p]; inner = H.chart.__jhVolSeries ? H.chart.__jhVolSeries.options().visible : 'none'; } catch (e) {}
  return Object.assign({}, st, {paneH: r ? Math.round(r.height) : 0, paneW: r ? Math.round(r.width) : 0, innerVisible: inner}); } catch (e) { return {err: String(e).slice(0, 160)}; } }"""


def yahoo(sym, interval):
    try:
        req = urllib.request.Request("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=2y&interval=%s" % (sym, interval), headers={"User-Agent": "Mozilla/5.0"})
        d = json.loads(urllib.request.urlopen(req, timeout=30).read())
        res = d["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        return {datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d"): q["volume"][i] for i, t in enumerate(res["timestamp"]) if q["volume"][i]}
    except Exception:  # noqa: BLE001
        return {}


def wait_deploy(r):
    for _ in range(60):
        js, dock, ch = p8040.get("/jh-chart-pro-vol.js"), p8040.get("/jh-chart-pro-dock.js"), p8040.get("/chart.html")
        if "consolidate" in js and "jh-chart-pro-vol" in dock and "smooth=20261216c" in ch:
            r.kv(deployed=True)
            return True
        time.sleep(20)
    r.kv(deployed=False)
    return False


def wait_vol(frame, need_dark, secs=50):
    st = None
    for _ in range(secs):
        st = p8040.safe_eval(frame, STATE_JS)
        if isinstance(st, dict) and st.get("cons") and (not need_dark or st.get("dark")):
            return st, True
        frame.wait_for_timeout(1000)
    return st, False


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        if not wait_deploy(r):
            r.warn("deploy not seen yet; checking what is live")
        sp = p8040.ensure_playwright(r.log)
        with sp() as pw:
            br = p8040.launch(pw, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(6000)
            r.section("1. chart-pro on a desktop")
            for sym, tf, ys, yint, dark in (("SPY", "1D", "SPY", "1d", True), ("AAPL", "1D", "AAPL", "1d", True), ("NVDA", "1W", "NVDA", "1wk", True),
                                            ("BTCUSD", "1D", "BTC-USD", "1d", False), ("BTCUSD", "1W", "BTC-USD", "1wk", False)):
                page.goto("%s/chart-pro.html?s=%s&tf=%s&nocache=%d" % (BASE, sym, tf, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                if not p8040.wait_pro(page, r.log, sym, True):
                    fails.append("%s %s: chart-pro never ready" % (sym, tf))
                    continue
                p8040.safe_eval(page, "(s) => { ChartController.loadTicker(s); return true; }", sym)
                st, ok = wait_vol(page, dark)
                r.log("%s %s: %s" % (sym, tf, json.dumps(st)[:900]))
                if not ok:
                    fails.append("%s %s: panel not complete (%s)" % (sym, tf, json.dumps(st)[:200]))
                    continue
                if st.get("paneH", 0) < 100 or st.get("innerVisible") not in (False, "none"):
                    fails.append("%s %s: panel height %s, in-chart volume visible %s" % (sym, tf, st.get("paneH"), st.get("innerVisible")))
                leg = st.get("legend") or ""
                if "Volume" not in leg or "SMAVG (15)" not in leg:
                    fails.append("%s %s: legend %r" % (sym, tf, leg))
                if dark and "Dark pools" not in leg:
                    fails.append("%s %s: no dark-pool read in the legend" % (sym, tf))
                yv = yahoo(ys, yint)
                tail = st.get("tail") or []
                checked, off = 0, []
                for d, v in tail[:-1]:
                    k = d
                    if yint == "1wk":
                        k = next((x for x in yv if abs((datetime.fromisoformat(x) - datetime.fromisoformat(d)).days) <= 1), d)
                    if k in yv and yv[k]:
                        checked += 1
                        if abs(v / yv[k] - 1) > 0.01:
                            off.append((d, v, yv[k]))
                r.log("%s %s vs Yahoo: %d finished bars checked, off by more than 1%%: %s" % (sym, tf, checked, off))
                if checked < 3 or off:
                    fails.append("%s %s: volume vs Yahoo checked %d, off %s" % (sym, tf, checked, off[:3]))
                if sym in ("SPY", "BTCUSD") and tf == "1D" or (sym == "NVDA"):
                    page.mouse.move(1000, 380)
                    page.wait_for_timeout(700)
                    shots["desktop-%s-%s" % (sym, tf)] = page.screenshot(type="jpeg", quality=62)
                    hv = p8040.safe_eval(page, STATE_JS)
                    r.log("%s %s hover legend: %s" % (sym, tf, (hv or {}).get("legend")))

            r.section("2. VIP Second chart frame on the main chart")
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if p8040.safe_eval(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                    break
                page.wait_for_timeout(1000)
            mainv = p8040.safe_eval(page, "() => ({panes: document.querySelectorAll('.jhv-pane').length, proVol: !!window.jhProVol, last: (window.lastBars||[]).slice(-3).map(b => b.volume)})")
            r.log("main chart before: %s" % mainv)
            p8040.safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
            frame = None
            for _ in range(60):
                page.wait_for_timeout(1000)
                el = page.query_selector("#jh-second iframe")
                frame = el.content_frame() if el else None
                if frame and p8040.safe_eval(frame, "() => !!window.jhProVol && !!document.querySelector('.jhv-pane')") is True:
                    break
            if frame:
                st, ok = wait_vol(frame, True)
                r.log("vip: %s" % json.dumps(st)[:700])
                if not ok:
                    fails.append("vip: panel not complete")
                page.wait_for_timeout(1500)
                shots["desktop-vip-second"] = page.screenshot(type="jpeg", quality=62)
            else:
                fails.append("vip: frame never showed the volume panel")
            mainv2 = p8040.safe_eval(page, "() => ({panes: document.querySelectorAll('.jhv-pane').length, proVol: !!window.jhProVol})")
            r.log("main chart after: %s" % mainv2)
            if (mainv2 or {}).get("panes") or (mainv2 or {}).get("proVol"):
                fails.append("main chart picked up the second chart's volume panel")
            ctx.close()

            r.section("3. phone")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(5000)
            page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "phone", True):
                st, ok = wait_vol(page, True)
                r.log("phone: %s" % json.dumps(st)[:600])
                if not ok or not (90 <= (st or {}).get("paneH", 0) <= 120):
                    fails.append("phone: panel %s" % json.dumps(st)[:160])
                shots["phone-chart-pro"] = page.screenshot(type="jpeg", quality=62)
            else:
                fails.append("phone chart-pro never ready")
            ctx.close()

            r.section("4. main chart panning, Bitcoin")
            g = {"__file__": _s.origin}
            exec(compile(Path(_s.origin).read_text().split("\nwith report(NAME)")[0], _s.origin, "exec"), g)
            exec(compile(Path(_t.origin).read_text().split("\nwith report(NAME)")[0], _t.origin, "exec"), g)
            ctx = br.new_context(viewport={"width": 1600, "height": 900})
            page = ctx.new_page()
            r.log("opened: %s" % g["open_chart"](page, "BTCUSD"))
            eng = p8040.safe_eval(page, "() => [...document.scripts].map(s => s.src).find(s => s.includes('jh-chart-engine.js')) || ''")
            r.log("engine c loaded: %s" % ("smooth=20261216c" in str(eng)))
            page.evaluate(g["LT_JS"])
            for tf in ("4h", "1h", "12h", "1d"):
                res = g["load_tf"](page, tf)
                page.wait_for_timeout(1500)
                m = g["session"](page)
                r.log("BTCUSD %s n=%s first=%s: %s" % (tf, res.get("n"), res.get("first"), m))
                if m["longest"] > 400 or m["new_frames"]:
                    fails.append("BTCUSD %s pan: %s" % (tf, m))
            ctx.close()
            br.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("proof: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("chart-pro volume panel matches Yahoo's consolidated volume, dark pools shown, main chart untouched; panning smooth")


if __name__ == "__main__":
    main()
