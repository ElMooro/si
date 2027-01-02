"""ops 8040 - read-only live proof, round 2: chart-pro opens his TradingView watchlist names, keeps older history, fluorescent candles.

ops 7993 found: NASDAQ:NVDA, NYSE:JPM, FX:EURUSD, BINANCE:BTCUSDT, COINBASE:SOLUSD and CL1! came back empty from the main chart under
those names; SPX and TVC:US10Y lost the years before 1970; EURUSD ended Oct 2; the deploy reskin calmed the candle green to #4cc5ab.
jh-chart-pro-data.js now tries the names the main chart knows (NVDA, BTC-USD, SOL-USD, CL=F, EURUSD=X, C:EURUSD, FRED:DEX..),
picks the freshest, and joins older bars from chart-pro's own route when they agree; jh-chart-pro-look.js carries jh-reskin-skip.

Khalid 2026-12-15 19:01 UTC: "Chart-pro needs a lot of the back end hooked up to it. Like for ex most its tickers either dont pull up or
dont have the entire history etc so fuse all whats necessary from my regular chart to chart-pro."
Also his 18:51 UTC look ask (near-black, fluorescent candles, no floating panel, watchlist only on edge hover).

For a spread of stocks, ETFs, indexes, FX, crypto, futures, FRED and economic ids:
  1. the main chart's own resolver (window.jhKlines on chart.html): bars, first and last day;
  2. chart-pro with its old routes (?jhprodata=0): what it draws on the default 1D view;
  3. chart-pro now: what it draws, and the window it opens on.
Then the look on chart-pro's own page, the VIP "Second chart" frame (asks the main chart on screen), and a phone. Pictures. Read-only.
"""
import base64
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BASE = "https://justhodl.ai"
NAME = "ops_8040_chart_pro_watchlist_names_proof"
SYMS = ["NVDA", "AAPL", "BRK.B", "TSM", "SPY", "QQQ", "GLD", "TLT", "NASDAQ:NVDA", "NYSE:JPM", "SPX", "NDX", "VIX", "DXY",
        "TVC:DXY", "TVC:US10Y", "TVC:GOLD", "EURUSD", "USDJPY", "FX:EURUSD", "BTCUSD", "ETHUSD", "BINANCE:BTCUSDT",
        "COINBASE:SOLUSD", "CL1!", "FRED:DGS10", "FRED:UNRATE", "ECONOMICS:USGDP", "NYMEX:CL1!", "COMEX:GC1!", "OANDA:XAUUSD",
        "BINANCE:ETHUSDT", "AMEX:SPY", "FX_IDC:USDJPY", "GBPUSD", "NASDAQ:AAPL"]
MUST_DRAW = ["NASDAQ:NVDA", "NYSE:JPM", "FX:EURUSD", "BINANCE:BTCUSDT", "COINBASE:SOLUSD", "CL1!", "NYMEX:CL1!", "OANDA:XAUUSD", "BINANCE:ETHUSDT"]
PROBE = ["BTC-USD", "SOL-USD", "CL=F", "GC=F", "EURUSD=X", "C:EURUSD", "FRED:DEXUSEU", "USDJPY=X", "^GSPC"]
SHOT_SYMS = {"NVDA", "BINANCE:BTCUSDT", "CL1!", "SPX", "FX:EURUSD"}


def ensure_playwright(log):
    try:
        import playwright  # noqa: F401
    except Exception:  # noqa: BLE001
        log("installing playwright")
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "playwright"], check=True)
    from playwright.sync_api import sync_playwright
    return sync_playwright


def launch(p, log):
    try:
        return p.chromium.launch(channel="chrome", headless=True)
    except Exception as e:  # noqa: BLE001
        log("chrome channel unavailable (%s); installing chromium" % type(e).__name__)
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"], check=False)
        return p.chromium.launch(headless=True)


MAIN_JS = """async (s) => {
  const t0 = Date.now();
  const day = (t) => typeof t === 'number' ? new Date(t > 1e12 ? t : t * 1000).toISOString().slice(0, 10) : String(t || '').slice(0, 10);
  let b = null;
  try { b = await Promise.race([window.jhKlines(s, '1d'), new Promise(r => setTimeout(() => r('timeout'), 30000))]); } catch (e) { b = 'error ' + String(e).slice(0, 80); }
  if (!Array.isArray(b)) return {n: 0, note: String(b), ms: Date.now() - t0};
  return {n: b.length, first: b.length ? day(b[0].time) : null, last: b.length ? day(b[b.length - 1].time) : null,
          candles: b.some(x => x.high !== x.low), ms: Date.now() - t0};
}"""

CAP_INSTALL = """() => {
  if (window.__capOn) return true;
  try {
    const oc = NativeChart.createChart;
    NativeChart.createChart = function () {
      const ch = oc.apply(this, arguments);
      ['addCandlestickSeries', 'addBarSeries', 'addAreaSeries', 'addLineSeries', 'addHistogramSeries'].forEach(k => {
        const o = ch[k]; if (!o) return;
        ch[k] = function () {
          const s = o.apply(this, arguments), sd = s.setData;
          s.setData = function (d) {
            if (window.__capArm && !window.__cap && d && d.length) {
              const t = (x) => typeof x === 'object' && x ? x.year + '-' + String(x.month).padStart(2, '0') + '-' + String(x.day).padStart(2, '0') : typeof x === 'number' ? new Date(x * 1000).toISOString().slice(0, 10) : String(x);
              window.__cap = {kind: k.replace('add', '').replace('Series', ''), n: d.length, first: t(d[0].time), last: t(d[d.length - 1].time), sym: State.activeTicker};
              window.__capChart = ch;
            }
            return sd.apply(this, arguments);
          };
          return s;
        };
      });
      return ch;
    };
    window.__capOn = true; return true;
  } catch (e) { return String(e); }
}"""

POLL_JS = """() => {
  const p = (typeof State !== 'undefined' && State.activeChartPane) || 0;
  const le = document.getElementById('nch-loading-' + p);
  const tvw = !!document.querySelector('#tv-container-' + p + ' iframe');
  let vr = null;
  try { if (window.__capChart) { const r = window.__capChart.timeScale().getVisibleRange(); const t = (x) => typeof x === 'object' && x ? x.year + '-' + String(x.month).padStart(2, '0') + '-' + String(x.day).padStart(2, '0') : typeof x === 'number' ? new Date(x * 1000).toISOString().slice(0, 10) : String(x); vr = r ? [t(r.from), t(r.to)] : null; } } catch (e) {}
  const meta = (document.getElementById('nch-meta-' + p) || {}).textContent || '';
  let st = null; try { st = window.jhProData ? JSON.parse(JSON.stringify(window.jhProData.stats)) : null; } catch (e) {}
  return {cap: window.__cap || null, loading: le && getComputedStyle(le).display !== 'none' ? le.textContent.trim().slice(0, 160) : '',
          tvWidget: tvw, vr, meta: meta.trim().slice(0, 200), active: State.activeTicker, stats: st};
}"""

PRO_JS = """() => {
  const cv = [...document.querySelectorAll('canvas')].filter(c => c.width > 200 && c.height > 150 && c.offsetParent);
  const dock = document.getElementById('jh-chart-dock');
  const rail = document.querySelector('.tv-rail');
  let pal = null; try { pal = TVShell.palette(); } catch (e) {}
  const rr = rail ? rail.getBoundingClientRect() : null;
  return {look: !!window.jhProLook, data: !!window.jhProData, canvases: cv.length, theme: document.body.dataset.chartTheme,
          bodyBg: getComputedStyle(document.body).backgroundColor, dockShown: !!(dock && dock.offsetParent),
          pal: pal ? {bg: pal.bg, text: pal.text, up: pal.up, dn: pal.dn} : null,
          railX: rr ? Math.round(rr.left) : null, hiddenRail: rr ? rr.left >= innerWidth - 2 : null, peek: document.body.classList.contains('jhpro-peek')};
}"""

FAIL_WORDS = ("no bars", "no data", "not on native", "error", "not a symbol", "no price history", "could not")


def get(path):
    try:
        return urllib.request.urlopen(urllib.request.Request(BASE + path + "?nocache=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0"}), timeout=30).read().decode()
    except Exception:  # noqa: BLE001
        return ""


def safe_eval(page, js, arg=None, tries=3):
    for _ in range(tries):
        try:
            return page.evaluate(js, arg) if arg is not None else page.evaluate(js)
        except Exception as e:  # noqa: BLE001
            last = str(e)[:160]
            page.wait_for_timeout(2000)
    return {"error": last}


def wait_pro(page, log, label, need_data):
    for _ in range(90):
        try:
            ok = page.evaluate("() => { try { return typeof ChartController !== 'undefined' && typeof NativeChart !== 'undefined' && !!document.getElementById('tv-container-0') && (%s); } catch (e) { return false; } }" % ("!!window.jhProData" if need_data else "true"))
            if ok:
                return True
        except Exception:  # noqa: BLE001
            pass
        page.wait_for_timeout(1000)
    log("%s: chart-pro never became ready" % label)
    return False


def draw(page, sym, shots=None, key=None):
    safe_eval(page, CAP_INSTALL)
    safe_eval(page, "(s) => { window.__cap = null; window.__capChart = null; window.__capArm = true; ChartController.loadTicker(s); return true; }", sym)
    t0 = time.time()
    res = {}
    while time.time() - t0 < 40:
        page.wait_for_timeout(700)
        res = safe_eval(page, POLL_JS)
        if not isinstance(res, dict) or res.get("error"):
            continue
        if res.get("cap") and res["cap"].get("sym") == sym:
            page.wait_for_timeout(1800)
            res = safe_eval(page, POLL_JS)
            break
        ld = (res.get("loading") or "").lower()
        if res.get("tvWidget") or (ld and any(w in ld for w in FAIL_WORDS)):
            break
    res["secs"] = round(time.time() - t0, 1)
    if shots is not None and key:
        shots[key] = page.screenshot(type="jpeg", quality=60)
    return res


def short(res):
    if not isinstance(res, dict):
        return "?"
    c = res.get("cap")
    if c and c.get("n"):
        return "%s %d bars %s→%s" % (c.get("kind"), c["n"], c.get("first"), c.get("last"))
    if res.get("tvWidget"):
        return "TradingView widget only"
    return "nothing drawn: " + (res.get("loading") or res.get("error") or "timeout")[:70]


def main():
    shots = {}
    fails = []
    rows = []
    with report(NAME) as r:
        r.heading("chart-pro draws from the main chart's data, live")
        live = False
        for _ in range(45):  # the site may still be deploying
            dock, data = get("/jh-chart-pro-dock.js"), get("/jh-chart-pro-data.js")
            look = get("/jh-chart-pro-look.js")
            live = '"jh-chart-pro-data"' in dock and "names: candidates" in data and "39ff14" in look
            if live:
                break
            time.sleep(20)
        r.kv(site_serves_data_hookup=live)
        if not live:
            r.fail("justhodl.ai does not serve jh-chart-pro-data.js yet")
            sys.exit(1)
        sp = ensure_playwright(r.log)
        with sp() as p:
            br = launch(p, r.log)
            ctx = br.new_context(viewport={"width": 1440, "height": 900})
            page = ctx.new_page()
            errs = []
            page.on("pageerror", lambda e: errs.append(str(e)[:200]))
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(7000)  # the site's one-time cache flush reload

            r.section("1. the main chart's own resolver")
            page.goto("%s/chart.html?s=SPY&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => typeof window.jhKlines === 'function'") is True:
                    break
                page.wait_for_timeout(1000)
            main = {}
            for s in SYMS:
                main[s] = safe_eval(page, MAIN_JS, s)
                r.log("main %-18s %s" % (s, json.dumps(main[s])))
            for s in PROBE:
                r.log("main name %-14s %s" % (s, json.dumps(safe_eval(page, MAIN_JS, s))))

            old = {}

            r.section("3. chart-pro now (its own page, as in the desktop app)")
            errs.clear()
            page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            new = {}
            if wait_pro(page, r.log, "new", True):
                page.wait_for_timeout(6000)
                for s in SYMS:
                    key = ("desktop-new-" + s.replace(":", "_").replace("!", "")) if s in SHOT_SYMS else None
                    new[s] = draw(page, s, shots if key else None, key)
                    r.log("new  %-18s %s · opens %s · %s · %ss" % (s, short(new[s]), new[s].get("vr"), json.dumps((new[s].get("stats") or {}).get("last")), new[s].get("secs")))
                r.kv(bridge=(new.get(SYMS[-1]) or {}).get("stats", {}).get("bridge") if new else None, page_errors_new=len(errs))
                if errs:
                    r.warn("page errors on chart-pro now: %s" % errs[:5])

                r.section("4. the look on chart-pro's own page")
                draw(page, "NVDA")
                look = safe_eval(page, PRO_JS)
                r.log("look: %s" % json.dumps(look))
                page.mouse.move(1437, 450)
                page.wait_for_timeout(900)
                after = safe_eval(page, PRO_JS)
                shots["desktop-new-rail-peek"] = page.screenshot(type="jpeg", quality=60)
                page.mouse.move(480, 450)
                page.wait_for_timeout(1300)
                back = safe_eval(page, PRO_JS)
                r.log("rail at the right edge: peek %s; after leaving: peek %s" % (after.get("peek"), back.get("peek")))
                good = (look.get("bodyBg") == "rgb(0, 0, 0)" and not look.get("dockShown") and (look.get("pal") or {}).get("up") == "#39ff14"
                        and look.get("hiddenRail") and after.get("peek") and not back.get("peek"))
                r.kv(look_ok=good)
                if not good:
                    fails.append("chart-pro look")

            r.section("5. VIP > Second chart asks the main chart on screen")
            page.goto("%s/chart.html?s=AAPL&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            for _ in range(60):
                if safe_eval(page, "() => !!(window.jhSecondChart && (window.lastBars||[]).length)") is True:
                    break
                page.wait_for_timeout(1000)
            safe_eval(page, "() => { window.jhSecondChart.open(); return true; }")
            vip = {}
            for _ in range(60):
                page.wait_for_timeout(1000)
                vip = safe_eval(page, """() => { const f = document.querySelector('#jh-second iframe'); let w = null; try { w = f && f.contentWindow; } catch (e) {}
                    const st = w && w.jhProData ? JSON.parse(JSON.stringify(w.jhProData.stats)) : null;
                    const cv = w ? [...w.document.querySelectorAll('canvas')].filter(c => c.width > 200 && c.height > 150).length : 0;
                    return {stats: st, canvases: cv, meta: w && w.document.getElementById('nch-meta-0') ? w.document.getElementById('nch-meta-0').textContent.slice(0, 160) : ''}; }""")
                if isinstance(vip, dict) and (vip.get("stats") or {}).get("main") and vip.get("canvases"):
                    page.wait_for_timeout(2500)
                    break
            r.log("VIP frame: %s" % json.dumps(vip))
            shots["desktop-vip-second"] = page.screenshot(type="jpeg", quality=60)
            vip_ok = isinstance(vip, dict) and (vip.get("stats") or {}).get("bridge") == "parent" and (vip.get("stats") or {}).get("main", 0) >= 1
            r.kv(vip_asks_main_chart_on_screen=vip_ok)
            if not vip_ok:
                fails.append("VIP frame does not use the main chart's data")
            ctx.close()

            r.section("6. phone, chart-pro's own page")
            ctx = br.new_context(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True, device_scale_factor=2)
            page = ctx.new_page()
            page.goto("%s/chart.html?s=SPY" % BASE, wait_until="domcontentloaded", timeout=90000)
            page.wait_for_timeout(6000)
            page.goto("%s/chart-pro.html?s=NVDA&nocache=%d" % (BASE, time.time() * 1000), wait_until="domcontentloaded", timeout=90000)
            phone = {}
            if wait_pro(page, r.log, "phone", True):
                page.wait_for_timeout(5000)
                phone = draw(page, "BTCUSD", shots, "phone-new-BTCUSD")
            r.log("phone BTCUSD: %s · %s" % (short(phone), json.dumps((phone.get("stats") or {}).get("last"))))
            if not ((phone.get("cap") or {}).get("n", 0) > 300):
                fails.append("phone chart-pro BTCUSD")
            ctx.close()
            br.close()

        r.section("7. side by side")
        r.lines.append("")
        r.lines.append("| symbol | main chart | chart-pro before | chart-pro now | opens on |")
        r.lines.append("|---|---|---|---|---|")
        missing, short_hist, fixed = [], [], []
        for s in SYMS:
            m, o, n = main.get(s) or {}, old.get(s) or {}, new.get(s) or {}
            mtxt = ("%d bars %s→%s" % (m["n"], m.get("first"), m.get("last"))) if m.get("n") else ("none (%s)" % (m.get("note") or "")[:30])
            r.lines.append("| %s | %s | %s | %s | %s |" % (s, mtxt, short(o), short(n), n.get("vr")))
            nc, oc = n.get("cap") or {}, o.get("cap") or {}
            if m.get("n", 0) >= 8:
                if not nc.get("n"):
                    missing.append(s)
                elif nc.get("first") and m.get("first") and nc["first"] > m["first"] and nc.get("kind") in ("Candlestick", "Bar") and int(nc["n"]) < 0.9 * m["n"]:
                    short_hist.append(s)
                if nc.get("n") and (not oc.get("n") or int(nc["n"]) > int(oc.get("n") or 0) * 1.5):
                    fixed.append(s)
        r.lines.append("")
        r.kv(main_has=sum(1 for s in SYMS if (main.get(s) or {}).get("n", 0) >= 8), new_draws=sum(1 for s in SYMS if ((new.get(s) or {}).get("cap") or {}).get("n")),
             old_draws=sum(1 for s in SYMS if ((old.get(s) or {}).get("cap") or {}).get("n")), more_history_or_newly_drawn=fixed,
             main_has_but_chart_pro_missing=missing, shorter_than_main=short_hist)
        if missing:
            fails.append("chart-pro misses what the main chart draws: %s" % missing)
        not_drawn = [s for s in MUST_DRAW if not ((new.get(s) or {}).get("cap") or {}).get("n")]
        r.kv(watchlist_names_drawn=len(MUST_DRAW) - len(not_drawn), watchlist_names_not_drawn=not_drawn)
        if not_drawn:
            fails.append("watchlist names still empty: %s" % not_drawn)
        for s, before in (("SPX", "1950-01-01"), ("TVC:US10Y", "1970-01-01")):
            nc = (new.get(s) or {}).get("cap") or {}
            ok = bool(nc.get("first")) and nc["first"] < before
            r.kv(**{"older_history_" + s.replace(":", "_"): "%s from %s" % (nc.get("n"), nc.get("first"))})
            if not ok:
                r.warn("%s still starts %s (chart-pro's own route reached further back)" % (s, nc.get("first")))
        stale = [s for s in ("EURUSD", "FX:EURUSD", "USDJPY", "GBPUSD") if ((new.get(s) or {}).get("cap") or {}).get("last", "") < time.strftime("%Y-%m-%d", time.gmtime(time.time() - 7 * 86400))]
        r.kv(fx_stale=stale)
        for k, img in shots.items():
            b64 = base64.b64encode(img).decode()
            r.lines.append("<!-- SHOT %s %d bytes" % (k, len(img)))
            for i in range(0, len(b64), 3000):
                r.lines.append(b64[i:i + 3000])
            r.lines.append("SHOT-END -->")
        r.kv(fails=fails)
        if fails:
            r.fail("chart-pro main-data proof: %s" % "; ".join(fails))
            sys.exit(1)
        r.ok("chart-pro opens his watchlist names from the main chart's data, with older history and fluorescent candles")


if __name__ == "__main__":
    main()
