#!/usr/bin/env python3
"""ops 8645 - live proof (rerun of 8644 after the phone legend fix and the toolbar VP button) of the second chart's professional volume: volume at price (POC, value area) and anchored VWAP painted
over chart-pro's price pane, climax / dry-up emphasis and the up/down volume ratio in Vol mode. Desktop (VIP Second chart window
on chart.html) and phone (chart-pro on its own). Read-only.
Khalid, 2026-12-16 20:33 UTC: "Transform the volume on chart 2 or chart pro how professional do their volume".
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8645_chart_pro_pro_volume_recheck"
BASE = "https://justhodl.ai"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
PHONE_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1 jh-ops"
ST_JS = """() => { try { const st = window.jhProVol && window.jhProVol.state(0); if (!st) return {none: true};
  const ov = document.querySelector('.jhv-ov'), host = ov && ov.parentNode, leg = document.querySelector('.jhv-leg'), pane = document.querySelector('.jhv-pane');
  let ink = 0; if (ov && ov.width && ov.height) { const d = ov.getContext('2d').getImageData(0, 0, ov.width, ov.height).data; for (let i = 3; i < d.length; i += 16) if (d[i] > 0) ink++; }
  const vr = (() => { try { const tn = t => typeof t === 'number' ? t : typeof t === 'object' ? Date.UTC(t.year, t.month - 1, t.day) / 1000 : Date.parse(String(t).length <= 10 ? t + 'T00:00:00Z' : t) / 1000;
    const H = State._charts[0]; const r = H.chart.timeScale().getVisibleRange(); const a = H.bars.filter(b => tn(b.time) >= tn(r.from) && tn(b.time) <= tn(r.to));
    return {lo: Math.min(...a.map(b => +b.low)), hi: Math.max(...a.map(b => +b.high)), n: a.length}; } catch (e) { return null; } })();
  return {bars: st.bars, cons: !!st.cons, mode: st.mode, vp: st.vp, vwapMode: st.vwapMode, pick: st.vwapPick, overlay: st.overlay, size: st.overlaySize,
    host: host ? [host.clientWidth, host.clientHeight] : null, ink: ink, dates: st.dates, panelDates: st.panelDates, range: st.range, legend: (st.legend || '').slice(0, 260),
    legW: leg ? Math.round(leg.scrollWidth) : 0, paneW: pane ? Math.round(pane.clientWidth) : 0, vis: vr, vw: window.innerWidth}; } catch (e) { return {err: String(e).slice(0, 200)}; } }"""


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def ev(target, js, arg=None):
    try:
        return target.evaluate(js, arg) if arg is not None else target.evaluate(js)
    except Exception as e:  # noqa: BLE001
        return {"err": str(e)[:160]}


def main():
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        live = False
        for _ in range(45):
            try:
                if ".jhv-leg .inst{display:none}" in fetch(BASE + "/jh-chart-pro-vol.js?t=%d" % (time.time() * 1000)):
                    live = True
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        check(live, "the site serves the new chart-pro volume script")

        def wait(target, pred, n=90):
            st = {}
            for _ in range(n):
                st = ev(target, ST_JS) or {}
                if pred(st):
                    return st
                time.sleep(0.8)
            return st

        def prove(target, label, page, shot_loc, phone):
            ev(target, "() => { window.jhProVol.setMode('vol'); window.jhProVol.setOverlay({vp: true, vwap: 'lh'}); return 1; }")
            st = wait(target, lambda s: s.get("cons") and (s.get("overlay") or {}).get("vp") and len((s.get("overlay") or {}).get("vwap") or []) == 2)
            r.log("%s L+H: %s" % (label, json.dumps(st)[:900]))
            ov, vis = st.get("overlay") or {}, st.get("vis") or {}
            vp = ov.get("vp") or {}
            check(bool(vp) and vis and vis["lo"] <= vp.get("val", -1) < vp.get("poc", -1) < vp.get("vah", -1) <= vis["hi"] * 1.0001,
                  "%s: volume at price drawn, VAL %s < POC %s < VAH %s inside the candles' range %s-%s" % (label, vp.get("val"), vp.get("poc"), vp.get("vah"), vis.get("lo"), vis.get("hi")))
            check(0.69 <= (vp.get("share") or 0) <= 0.95, "%s: value area holds %.0f%% of the volume on screen" % (label, 100 * (vp.get("share") or 0)))
            check(len(ov.get("vwap") or []) == 2 and all(vis["lo"] <= w["value"] <= vis["hi"] for w in ov["vwap"]), "%s: VWAP from the low and the high: %s" % (label, ov.get("vwap")))
            check((st.get("ink") or 0) > 500, "%s: the overlay paints over the price pane (%s inked points)" % (label, st.get("ink")))
            check(bool(st.get("size")) and st["size"][0] == "%dpx" % st["host"][0], "%s: overlay covers the price pane (%s over %s)" % (label, st.get("size"), st.get("host")))
            check("VP" in (st.get("legend") or "") and "VWAP" in (st.get("legend") or ""), "%s: VP and VWAP buttons in the volume legend" % label)
            if not phone:
                check("RVol" in (st.get("legend") or "") and "U/D 50" in (st.get("legend") or ""), "%s: Vol mode reads RVol and the 50-bar up/down volume ratio: %s" % (label, (st.get("legend") or "")[:200]))
            d0 = st.get("dates")
            if phone:
                ev(target, "() => { const h = document.getElementById('nch-chart-0'); if (h) h.scrollIntoView({block: 'start'}); return 1; }")
                time.sleep(1.0)
            shots[label + "-1-vp-vwap"] = page.screenshot(type="jpeg", quality=64)
            if shot_loc is not None:
                try:
                    shots[label + "-1-price-pane"] = shot_loc.screenshot(type="jpeg", quality=74)
                except Exception as e:  # noqa: BLE001
                    r.warn("%s price pane picture: %s" % (label, str(e)[:100]))
            # zoom: the profile follows the bars on screen
            ev(target, "() => { const H = State._charts[0]; const r = H.chart.timeScale().getVisibleLogicalRange(); H.chart.timeScale().setVisibleLogicalRange({from: r.to - 60, to: r.to}); return 1; }")
            time.sleep(1.5)
            z = ev(target, ST_JS) or {}
            zo = (z.get("overlay") or {})
            check(zo.get("from") and zo.get("from") != ov.get("from") and (zo.get("vp") or {}).get("poc"), "%s: zoomed in, the profile is redrawn for the bars on screen (%s -> %s, POC %s)" % (label, ov.get("from"), zo.get("from"), (zo.get("vp") or {}).get("poc")))
            # YTD with bands, then a picked anchor
            ev(target, "() => window.jhProVol.setOverlay({vwap: 'ytd'})")
            time.sleep(1.2)
            y = ev(target, ST_JS) or {}
            yw = ((y.get("overlay") or {}).get("vwap") or [{}])[0]
            check(yw.get("k") == "ytd" and str(yw.get("at", "")).startswith("2026") and yw.get("sd", 0) > 0, "%s: VWAP from the start of the year with its bands: %s" % (label, yw))
            shots[label + "-2-ytd-zoom"] = page.screenshot(type="jpeg", quality=64)
            ev(target, "() => window.jhProVol.setOverlay({vwap: 'pick', at: '2026-10-14'})")
            time.sleep(1.2)
            pk = ev(target, ST_JS) or {}
            pw = ((pk.get("overlay") or {}).get("vwap") or [{}])[0]
            check(pw.get("k") == "pick" and "2026-10-1" in str(pw.get("at")), "%s: VWAP from a chosen bar (Oct 14): %s" % (label, pw))
            tb = ev(target, """() => { const b = document.getElementById('vp-btn'); if (!b) return {none: true}; b.click();
              const a = window.jhProVol.state(0).vp; b.click(); const z = window.jhProVol.state(0).vp;
              const old = [...document.querySelectorAll('.jhf-vp')].filter(c => getComputedStyle(c).display !== 'none').length; return {afterOne: a, afterTwo: z, oldShown: old}; }""") or {}
            check(tb.get("none") or (tb.get("afterOne") is False and tb.get("afterTwo") is True and tb.get("oldShown") == 0), "%s: the toolbar's VP button turns this profile off and on, one profile only: %s" % (label, tb))
            ev(target, "() => window.jhProVol.setOverlay({vp: false, vwap: 'off'})")
            time.sleep(1.0)
            off = ev(target, ST_JS) or {}
            check(off.get("ink") == 0, "%s: VP and VWAP turn off cleanly (%s inked points)" % (label, off.get("ink")))
            ev(target, "() => window.jhProVol.setOverlay({vp: true, vwap: 'lh'})")
            time.sleep(1.0)
            back = ev(target, ST_JS) or {}
            check(back.get("dates") == back.get("panelDates"), "%s: volume panel and candles still on the same dates (%s)" % (label, back.get("dates")))
            r.log("%s dates before zoom %s, after %s" % (label, d0, back.get("dates")))
            if phone:
                check(st.get("legW", 999) <= st.get("paneW", 0) + 2, "%s: the volume legend fits the phone width (%s of %s px)" % (label, st.get("legW"), st.get("paneW")))

        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        with sync_playwright() as p:
            browser = A.launch(p, r.log)

            r.section("1. Desktop: VIP Second chart window on the main chart")
            ctx = browser.new_context(viewport={"width": 1600, "height": 950}, user_agent=UA)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            for sym in ("SPY", "BTCUSD"):
                page.goto("%s/chart.html?s=%s&nocache=%d" % (BASE, sym, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
                for _ in range(60):
                    if ev(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                        break
                    page.wait_for_timeout(1000)
                ev(page, "() => { window.jhSecondChart.open(); return true; }")
                frame = None
                for _ in range(60):
                    page.wait_for_timeout(1000)
                    el = page.query_selector("#jh-second iframe")
                    frame = el.content_frame() if el else None
                    if frame and ev(frame, "() => !!window.jhProVol && !!document.querySelector('.jhv-ov')") is True:
                        break
                if not check(frame is not None and ev(frame, "() => !!document.querySelector('.jhv-ov')") is True, "%s: Second chart window open with the price overlay" % sym):
                    continue
                prove(frame, "vip-" + sym, page, frame.locator("#nch-chart-0").first, False)
                ev(page, "() => { try { window.jhSecondChart.close && window.jhSecondChart.close(); } catch (e) {} return true; }")
            mainv = ev(page, "() => ({ov: document.querySelectorAll('.jhv-ov').length, proVol: !!window.jhProVol})")
            check(not (mainv or {}).get("ov") and not (mainv or {}).get("proVol"), "the main chart itself is untouched: %s" % mainv)
            check(not errs, "chart.html: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()

            r.section("2. Phone: chart-pro on its own")
            ctx = browser.new_context(viewport={"width": 390, "height": 844}, user_agent=PHONE_UA, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e, errs=errs: errs.append(str(e)[:180]))
            page.goto("%s/chart-pro.html?s=SPY&tf=1D&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            ok = wait(page, lambda s: bool(s.get("bars")) and s.get("size"), 120)
            if check(bool(ok.get("bars")), "phone: chart-pro ready with the volume panel and overlay"):
                prove(page, "phone-SPY", page, None, True)
            check(not errs, "phone chart-pro: no script error%s" % ((": " + "; ".join(errs[:3])) if errs else ""))
            ctx.close()
            browser.close()
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(problems=len(fails), screenshots=len(shots))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
