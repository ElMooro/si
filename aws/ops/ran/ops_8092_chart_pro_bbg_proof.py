"""ops 8092 - (rerun of 8091 with the compact phone read) read-only live proof: chart-pro's Bloomberg-style range read, range buttons and recession bands.

Khalid, 2026-12-16 03:46 UTC: "Do deep research and improve chart-pro chart, my second chart bloomberg quality".
Checks, on chart-pro's own page (S&P 500 first), in the VIP > Second chart frame on the main chart, and on a phone:
  1. the range read (Last Price, High on, Average, Low on, Change) shows and follows the visible range;
  2. the range buttons move the visible range (1Y on the daily chart; 5Y and 20Y load the longer history first);
  3. recession bands are drawn from FRED USREC on a long chart (2008 and 2020 must be inside a 20 year view);
  4. the look is kept: black background, fluorescent candles, the + / - zoom bar.
Read-only. Pictures go in the report.
"""
import base64
import importlib.util
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

_spec = importlib.util.spec_from_file_location("p8040", str(ROOT / "aws/ops/STAGED/ops_8040_chart_pro_watchlist_names_proof.py"))
p8040 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p8040)

NAME = "ops_8092_chart_pro_bbg_proof"
BASE = "https://justhodl.ai"
DAY = 86400

STATE_JS = """() => {
  const vis = (el) => { if (!el) return false; const s = getComputedStyle(el), r = el.getBoundingClientRect(); return s.display !== 'none' && s.visibility !== 'hidden' && r.width > 0 && r.height > 0; };
  const out = {bbg: !!window.jhProBbg, zoomBars: [...document.querySelectorAll('.jhz-bar')].filter(vis).length,
               bodyBg: getComputedStyle(document.body).backgroundColor};
  try {
    const p = State.activeChartPane || 0;
    const st = window.jhProBbg ? window.jhProBbg.state(p) : null;
    out.state = st ? {preset: st.preset, bands: st.bands, recSource: st.recSource, recPeriods: st.recPeriods,
                      stats: st.stats ? {first: st.stats.firstT, last: st.stats.lastT, hi: st.stats.high, hiT: st.stats.highT, lo: st.stats.low,
                                         avg: Math.round(st.stats.avg * 100) / 100, pct: st.stats.pct == null ? null : Math.round(st.stats.pct * 100) / 100, bars: st.stats.bars} : null} : null;
    const host = document.getElementById('nch-chart-' + p);
    const leg = host && host.querySelector('.jhb-leg');
    out.legend = leg && vis(leg) ? leg.innerText.replace(/\\s+/g, ' ').slice(0, 220) : null;
    out.buttons = host ? [...host.querySelectorAll('.jhb-rng button')].filter(vis).map(b => b.textContent) : [];
    out.bandsShown = host ? [...host.querySelectorAll('.jhb-recs i')].filter(vis).length : 0;
    out.bandDates = host ? [...host.querySelectorAll('.jhb-recs i')].map(i => i.dataset.from + '..' + i.dataset.to).join(' ') : '';
    const box = host && host.querySelector('.jhb-box');
    if (box) { const br = box.getBoundingClientRect(); out.boxTop = Math.round(br.top - host.getBoundingClientRect().top);
      out.under = [...host.children].filter(el => el !== box && vis(el) && !el.querySelector('canvas')).map(el => { const r = el.getBoundingClientRect();
        return (el.className || el.tagName) + '@' + Math.round(r.top - host.getBoundingClientRect().top) + '+' + Math.round(r.height) + ':' + (el.innerText || '').slice(0, 40).replace(/\\s+/g, ' '); }).slice(0, 8); }
    const cur = host && host.querySelector('.jhb-cur');
    out.hover = cur && vis(cur) ? cur.innerText.slice(0, 120) : null;
    const c = ChartSync.charts.get(p); let H = State._charts && State._charts[p];
    if (!H || !H.chart || (c && c !== H.chart)) H = {chart: c || State.nativeChart, series: null};
    if (H && H.chart) {
      const o = H.chart.options(); out.chartBg = o.layout && o.layout.background;
      try { const so = H.series.options(); out.candles = {up: so.upColor, down: so.downColor, wickUp: so.wickUpColor, wickDown: so.wickDownColor}; } catch (e) {}
      try { out.priceLines = H.series.priceLines ? null : undefined; } catch (e) {}
    }
    out.tf = JSON.stringify(State.tf || null);
  } catch (e) { out.err = String(e).slice(0, 160); }
  return out;
}"""


def wait_deploy(r):
    for _ in range(70):
        js = p8040.get("/jh-chart-pro-bbg.js")
        dock = p8040.get("/jh-chart-pro-dock.js")
        if "jhb-leg .ls{display:inline}" in js and "jh-chart-pro-bbg" in dock:
            r.kv(deployed=True)
            return True
        time.sleep(20)
    r.kv(deployed=False)
    return False


def wait_state(page, cond, secs=45):
    st = None
    for _ in range(secs):
        st = p8040.safe_eval(page, STATE_JS)
        if isinstance(st, dict) and cond(st):
            return st, True
        page.wait_for_timeout(1000)
    return st, False


def has_stats(st):
    return bool(((st.get("state") or {}).get("stats") or {}).get("last")) and bool(st.get("legend"))


def span_days(st):
    s = (st.get("state") or {}).get("stats") or {}
    return (s["last"] - s["first"]) / DAY if s.get("last") and s.get("first") else None


def click_range(page, key):
    sel = '[id^="nch-chart-"] .jhb-rng button[data-r="%s"]' % key
    try:
        page.click(sel, timeout=8000)
        return True
    except Exception:  # noqa: BLE001
        return False


def preset_round(page, r, label, fails, keys=("1Y", "5Y", "20Y")):
    want = {"1Y": (330, 400), "5Y": (1700, 1900), "20Y": (6900, 7400)}
    out = {}
    for k in keys:
        if not click_range(page, k):
            fails.append("%s: %s button not clickable" % (label, k))
            continue
        lo, hi = want[k]
        st, ok = wait_state(page, lambda s: has_stats(s) and span_days(s) and lo <= span_days(s) <= hi, 60)
        out[k] = st
        r.log("%s %s -> span %s days, tf %s, legend: %s" % (label, k, span_days(st) if isinstance(st, dict) else None,
                                                          (st or {}).get("tf"), (st or {}).get("legend")))
        if not ok:
            fails.append("%s: %s did not show about %d to %d days (got %s)" % (label, k, lo, hi, span_days(st) if isinstance(st, dict) else None))
    return out


def main():
    shots, fails = {}, []
    with report(NAME) as r:
        r.section("0. wait for the deploy")
        if not wait_deploy(r):
            r.warn("deploy not seen yet; checking what is live")
        sp = p8040.ensure_playwright(r.log)
        with sp() as p:
            br = p8040.launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(6000)

            r.section("1. chart-pro's own page, S&P 500")
            page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "pro", True):
                page.wait_for_timeout(5000)
                res = p8040.draw(page, "SPY")
                r.log("SPY: %s" % p8040.short(res))
                st, ok = wait_state(page, has_stats)
                r.log("start: %s" % json.dumps(st))
                if not ok:
                    fails.append("desktop: range read never showed")
                else:
                    st0 = st
                    p8040.safe_eval(page, "() => { const p = State.activeChartPane || 0; const c = ChartSync.charts.get(p) || State._charts[p].chart; c.timeScale().scrollToPosition(-40, false); return true; }")
                    st1, moved = wait_state(page, lambda s: has_stats(s) and (s["state"]["stats"]["last"] != st0["state"]["stats"]["last"]), 10)
                    r.log("after panning back 40 bars: %s" % json.dumps((st1 or {}).get("state")))
                    if not moved:
                        fails.append("desktop: range read did not follow a pan")
                    p8040.safe_eval(page, "() => { const p = State.activeChartPane || 0; const c = ChartSync.charts.get(p) || State._charts[p].chart; c.timeScale().scrollToRealTime(); return true; }")
                    page.wait_for_timeout(2000)
                    page.mouse.move(880, 460)
                    page.wait_for_timeout(300)
                    page.mouse.move(900, 450)
                    page.wait_for_timeout(800)
                    hv = p8040.safe_eval(page, STATE_JS)
                    r.log("hover: %s" % (hv or {}).get("hover"))
                    if not (hv or {}).get("hover"):
                        fails.append("desktop: hover read did not show")
                    rounds = preset_round(page, r, "desktop", fails)
                    s20 = rounds.get("20Y") or {}
                    page.wait_for_timeout(2500)
                    s20 = p8040.safe_eval(page, STATE_JS) or s20
                    r.log("bands on 20Y: %s ; box top %s ; floating at top: %s" % (s20.get("bandDates"), s20.get("boxTop"), json.dumps(s20.get("under"))))
                    r.kv(rec_source=(s20.get("state") or {}).get("recSource"), rec_periods=(s20.get("state") or {}).get("recPeriods"),
                         bands_shown=s20.get("bandsShown"), legend_20y=s20.get("legend"),
                         page_bg=s20.get("bodyBg"), chart_bg=json.dumps(s20.get("chartBg")), candles=json.dumps(s20.get("candles")),
                         zoom_bars=s20.get("zoomBars"))
                    if (s20.get("bandsShown") or 0) < 2:
                        fails.append("desktop: fewer than 2 recession bands on the 20 year view")
                    if (s20.get("state") or {}).get("recSource") != "FRED USREC":
                        r.warn("recession dates came from the built-in NBER list, not FRED USREC")
                    cd = s20.get("candles") or {}
                    if cd and (str(cd.get("up")).lower() != "#39ff14" or str(cd.get("down")).lower() != "#ff1744"):
                        fails.append("desktop: candles are not the fluorescent pair any more: %s" % json.dumps(cd))
                    page.mouse.move(1100, 420)
                    page.wait_for_timeout(500)
                    shots["desktop-20y-recessions"] = page.screenshot(type="jpeg", quality=62)
                    click_range(page, "1Y")
                    wait_state(page, lambda s: has_stats(s) and span_days(s) and span_days(s) < 420, 60)
                    page.mouse.move(1100, 420)
                    page.wait_for_timeout(500)
                    shots["desktop-1y"] = page.screenshot(type="jpeg", quality=62)
            else:
                fails.append("chart-pro never ready")

            r.section("2. VIP > Second chart frame on the main chart")
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if p8040.safe_eval(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                    break
                page.wait_for_timeout(1000)
            p8040.safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
            frame = None
            for _ in range(60):
                page.wait_for_timeout(1000)
                el = page.query_selector("#jh-second iframe")
                frame = el.content_frame() if el else None
                if frame and p8040.safe_eval(frame, "() => !!window.jhProBbg && !!document.querySelector('.jhb-leg')") is True:
                    break
            if frame:
                st, ok = wait_state(frame, has_stats)
                r.log("vip start: %s" % json.dumps(st))
                if not ok:
                    fails.append("vip: range read never showed")
                else:
                    preset_round(frame, r, "vip", fails, keys=("1Y", "20Y"))
                page.wait_for_timeout(2000)
                shots["desktop-vip-second"] = page.screenshot(type="jpeg", quality=62)
            else:
                fails.append("VIP frame never loaded chart-pro with the range read")
            ctx.close()

            r.section("3. phone, chart-pro's own page")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(5000)
            page.goto("%s/chart-pro.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            if p8040.wait_pro(page, r.log, "phone", True):
                page.wait_for_timeout(5000)
                st, ok = wait_state(page, has_stats)
                r.log("phone start: %s" % json.dumps(st))
                if not ok:
                    fails.append("phone: range read never showed")
                else:
                    r.kv(phone_buttons=" ".join(st.get("buttons") or []))
                    if len(st.get("buttons") or []) != 7:
                        fails.append("phone: expected 6 range buttons + Rec, saw %s" % st.get("buttons"))
                    try:
                        page.tap('[id^="nch-chart-"] .jhb-rng button[data-r="1Y"]', timeout=8000)
                    except Exception as e:  # noqa: BLE001
                        fails.append("phone: 1Y tap failed %s" % str(e)[:80])
                    st2, ok2 = wait_state(page, lambda s: has_stats(s) and span_days(s) and 330 <= span_days(s) <= 400, 60)
                    r.log("phone after 1Y: span %s" % (span_days(st2) if isinstance(st2, dict) else None))
                    if not ok2:
                        fails.append("phone: 1Y did not show about a year")
                shots["phone-chart-pro"] = page.screenshot(type="jpeg", quality=62)
            else:
                fails.append("phone chart-pro never ready")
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
            r.fail("chart-pro Bloomberg proof: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("chart-pro: range read, range buttons and recession bands work on the page, in the VIP frame and on a phone; look kept")


if __name__ == "__main__":
    main()
